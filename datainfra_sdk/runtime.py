"""The generated client owns all writes, episode markers, status transitions and counts."""

import os
from collections import defaultdict
from contextlib import closing, contextmanager
from datetime import date, datetime
from decimal import Decimal
from threading import BoundedSemaphore
from uuid import UUID

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json, RealDictCursor, execute_values
from psycopg2.pool import ThreadedConnectionPool

from .config import settings
from .schema import check_schema

I, S = sql.Identifier, sql.SQL


def _values(cur, statement, rows, template):
    return execute_values(
        cur, statement, rows, template=template, page_size=len(rows), fetch=True
    )


def _one(rows, description):
    if len(rows) != 1:
        raise ValueError(f"Expected one {description}, found {len(rows)}")
    return rows[0]


class _VersionClient:
    """Create one per worker process. A client can be shared by threads in that process."""

    def __init__(
        self, version, environment, *, config=None, reader_config=None, pool_size=4
    ):
        if not isinstance(pool_size, int) or pool_size < 1:
            raise ValueError("pool_size must be positive")
        self._version = version
        self._types = {c.name: c.type for c in version.columns}
        writer = settings(environment, config)
        self._reader = settings(environment, reader_config, reader=True)
        if any(
            str(writer[k]) != str(self._reader[k]) for k in ("host", "port", "dbname")
        ):
            raise ValueError("Writer and reader must target the same environment")
        self._pid = os.getpid()
        with self.readonly() as conn, conn.cursor() as cur:
            cur.execute("""
                SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls
                       OR has_schema_privilege(current_user,'public','CREATE')
                       OR EXISTS (SELECT FROM pg_class c WHERE c.relnamespace='public'::regnamespace
                           AND c.relkind IN ('r','p') AND
                           (has_table_privilege(c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
                            OR has_any_column_privilege(c.oid,'INSERT,UPDATE')))
                FROM pg_roles WHERE rolname=current_user
            """)
            if cur.fetchone()[0]:
                raise ValueError(
                    "The reader configuration must use a read-only database role"
                )
            if not check_schema(cur, version):
                raise ValueError(
                    f"Apply version {version.key!r} in {environment} first"
                )
        self._slots = BoundedSemaphore(pool_size)
        self._pool = ThreadedConnectionPool(1, pool_size, **writer)

    def _check_process(self):
        if os.getpid() != self._pid:
            raise RuntimeError(
                "Open a separate SDK client after starting each worker process"
            )

    def close(self):
        self._check_process()
        self._pool.closeall()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    @contextmanager
    def readonly(self):
        """Yield a connection authenticated as the configured read-only role."""
        self._check_process()
        with closing(psycopg2.connect(**self._reader)) as conn:
            conn.set_session(readonly=True)
            with conn:
                yield conn

    @contextmanager
    def _transaction(self):
        self._check_process()
        with self._slots:
            conn = self._pool.getconn()
            try:
                with conn, conn.cursor() as cur:
                    yield cur
            finally:
                self._pool.putconn(conn, close=bool(conn.closed))

    def ready(self, prerequisites=(), *, dataset_name=None, page_size=256):
        """Yield registered, unfinished LeRobots in UUID order, with their episode UUID lists."""
        if isinstance(prerequisites, str):
            prerequisites = [prerequisites]
        if not isinstance(page_size, int) or page_size < 1:
            raise ValueError("page_size must be positive")
        keys = set(prerequisites) | {"register_finish"}
        with self.readonly() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT version_key FROM public.version_info WHERE version_key=ANY(%s)",
                (list(keys),),
            )
            unknown = (
                keys - {"register_finish", "download_finish"} - {r[0] for r in cur}
            )
            if unknown:
                raise ValueError(f"Unknown prerequisite versions: {sorted(unknown)}")
        filters = [S("s.{} IS TRUE").format(I(k)) for k in sorted(keys)]
        filters.append(S("s.{} IS FALSE").format(I(self._version.key)))
        params = []
        if dataset_name is not None:
            filters.append(S("s.dataset_name=%s"))
            params.append(dataset_name)
        after = None
        while True:
            clauses = list(filters)
            args = list(params)
            if after is not None:
                clauses.append(S("s.lerobot_uuid>%s"))
                args.append(after)
            statement = S("""
                SELECT s.lerobot_uuid,s.lerobot_path,s.dataset_name,e.episode_count,e.episodes_uuid_list
                FROM public.status s JOIN public.lerobot_episode e USING (lerobot_uuid)
                WHERE {} ORDER BY s.lerobot_uuid LIMIT %s
            """).format(S(" AND ").join(clauses))
            with (
                self.readonly() as conn,
                conn.cursor(cursor_factory=RealDictCursor) as cur,
            ):
                cur.execute(statement, [*args, page_size])
                page = cur.fetchall()
            if not page:
                return
            yield from page
            after = page[-1]["lerobot_uuid"]

    def pending_episodes(self, lerobot_uuid):
        """Return the remaining episode UUIDs in local-ID order for a registered LeRobot."""
        robot = str(UUID(str(lerobot_uuid)))
        with self.readonly() as conn, conn.cursor() as cur:
            cur.execute(
                S("""
                SELECT episode_uuid FROM public.data WHERE lerobot_uuid=%s AND NOT {}
                ORDER BY in_lerobot_episode_id
            """).format(I(self._version.key)),
                (robot,),
            )
            return [r[0] for r in cur]

    def submit(self, episode, results=None):
        """Commit a processed episode. An omitted or empty mapping means processed with no outputs."""
        self.submit_many([(episode, {} if results is None else results)])

    def submit_many(self, items):
        """Atomically finish a batch of (episode UUID or (path, local id), result dict) pairs."""
        self._write(items, finish=True)

    def save_partial(self, episode, results):
        """Optional checkpoint for multi-stage processing. Complete later with submit()."""
        self.save_partial_many([(episode, results)])

    def save_partial_many(self, items):
        """Save (locator, results) pairs in one transaction, preserving completion state."""
        self._write(items, finish=False)

    def _prepare(self, items):
        by_id, by_path, outputs = [], [], []
        for index, (locator, values) in enumerate(items):
            if not isinstance(values, dict) or values.keys() - self._types.keys():
                raise ValueError(
                    f"Results must be a dict using only {list(self._types)}"
                )
            if isinstance(locator, tuple) and len(locator) == 2:
                path, local_id = locator
                if not isinstance(path, str) or type(local_id) is not int:
                    raise ValueError(
                        "Expected (lerobot_path: str, in_lerobot_episode_id: int)"
                    )
                by_path.append((index, path, local_id))
            else:
                by_id.append((index, str(UUID(str(locator)))))
            outputs.append(values)
        return by_id, by_path, outputs

    def _write(self, items, *, finish):
        by_id, by_path, outputs = self._prepare(items)
        if not outputs:
            return
        with self._transaction() as cur:
            targets = []
            if by_id:
                targets.extend(
                    _values(
                        cur,
                        """
                    SELECT i.idx,d.episode_uuid,d.lerobot_uuid FROM (VALUES %s) i(idx,id)
                    JOIN public.data d ON d.episode_uuid=i.id
                """,
                        by_id,
                        "(%s::int,%s::uuid)",
                    )
                )
            if by_path:
                targets.extend(
                    _values(
                        cur,
                        """
                    SELECT i.idx,d.episode_uuid,d.lerobot_uuid FROM (VALUES %s) i(idx,path,id)
                    JOIN public.data d ON (d.lerobot_path,d.in_lerobot_episode_id)=(i.path,i.id)
                """,
                        by_path,
                        "(%s::int,%s::text,%s::int4)",
                    )
                )
            if sorted(row[0] for row in targets) != list(range(len(outputs))):
                raise ValueError("Missing or ambiguous episode locator")
            if len({row[1] for row in targets}) != len(outputs):
                raise ValueError("A batch may reference each episode only once")
            robots = sorted({row[2] for row in targets})
            self._lock_robots(cur, robots)
            groups = defaultdict(list)
            for idx, episode, robot in targets:
                values = outputs[idx]
                names = tuple(sorted(values))
                args = [self._parameter(n, values[n]) for n in names]
                groups[names].append((episode, robot, *args))
            for names, rows in groups.items():
                self._update_group(cur, names, rows, finish)
            if finish:
                self._complete(cur, robots)

    def _parameter(self, name, value):
        if value is None:
            return None
        if self._types[name] == "jsonb":
            return Json(value)
        if type(value) is UUID:
            return str(value)
        # Keep SQL composition and psycopg2 adapter objects out of result values.
        if type(value) not in (str, int, bool, float, Decimal, datetime, date):
            raise ValueError(f"Unsupported Python value for {name!r}")
        return value

    def _lock_robots(self, cur, robots):
        cur.execute(
            """
            SELECT lerobot_uuid FROM public.status WHERE lerobot_uuid=ANY(%s::uuid[])
            ORDER BY lerobot_uuid FOR UPDATE
        """,
            (robots,),
        )
        if [r[0] for r in cur] != robots:
            raise ValueError("Missing or ambiguous LeRobot status")

    def _update_group(self, cur, names, rows, finish):
        flag = I(self._version.key)
        assignments = [S("{}=d.{} OR {}").format(flag, flag, sql.Literal(finish))]
        matches, aliases = [], [I("ep"), I("robot")]
        for index, name in enumerate(names):
            dst, src = I(self._version.physical(name)), I(f"v{index}")
            aliases.append(src)
            assignments.append(S("{}=i.{}").format(dst, src))
            matches.append(S("d.{} IS NOT DISTINCT FROM i.{}").format(dst, src))
        # Replays of finished rows only compare values; they produce no new row versions.
        stmt = S("""
            WITH input({}) AS (VALUES %s), changed AS (
                UPDATE public.data d SET {} FROM input i
                WHERE d.episode_uuid=i.ep AND d.lerobot_uuid=i.robot AND NOT d.{}
                RETURNING 1
            )
            SELECT (SELECT count(*) FROM changed) + count(*)
            FROM public.data d JOIN input i ON d.episode_uuid=i.ep AND d.lerobot_uuid=i.robot
            WHERE d.{} AND ({})
        """).format(
            S(",").join(aliases),
            S(",").join(assignments),
            flag,
            flag,
            S(" AND ").join(matches) if matches else S("TRUE"),
        )
        types = ["uuid", "uuid", *(self._types[n] for n in names)]
        template = "(" + ",".join("%s::" + t for t in types) + ")"
        [(accepted,)] = _values(cur, stmt, rows, template)
        if accepted != len(rows):
            raise ValueError(
                "Conflicting result for a finished episode, or episode membership changed"
            )

    def _complete(self, cur, robots):
        # The status locks order all SDK writers for the same robot. Only fetch
        # the full registration manifest when a transition is actually possible.
        flag = I(self._version.key)
        cur.execute(
            S("""
            SELECT s.lerobot_uuid FROM public.status s WHERE s.lerobot_uuid=ANY(%s::uuid[])
            AND NOT s.{} AND NOT EXISTS (SELECT FROM public.data d
                WHERE d.lerobot_uuid=s.lerobot_uuid AND NOT d.{})
        """).format(flag, flag),
            (robots,),
        )
        complete = [r[0] for r in cur]
        for robot in complete:
            cur.execute(
                """
                SELECT episode_count,episodes_uuid_list FROM public.lerobot_episode
                WHERE lerobot_uuid=%s FOR SHARE
            """,
                (robot,),
            )
            count, expected = _one(cur.fetchall(), "registered LeRobot")
            cur.execute(
                "SELECT episode_uuid FROM public.data WHERE lerobot_uuid=%s", (robot,)
            )
            rows = [r[0] for r in cur]
            actual = set(rows)
            if not isinstance(expected, list) or not (
                len(rows) == len(actual) == count == len(expected)
                and actual == set(expected)
            ):
                raise ValueError(
                    f"Registered episode membership is inconsistent for {robot}"
                )
        if complete:
            cur.execute(
                S(
                    "UPDATE public.status SET {}=true WHERE lerobot_uuid=ANY(%s::uuid[]) AND NOT {}"
                ).format(flag, flag),
                (complete,),
            )
            transitions = cur.rowcount
            cur.execute(
                S("UPDATE public.status_statistic SET {}={}+%s").format(flag, flag),
                (transitions,),
            )
            if cur.rowcount != 1:
                raise ValueError("Expected exactly one status_statistic row")

    def submit_empty_lerobot(self, lerobot_uuid):
        """Finish a registered zero-episode LeRobot encountered by a worker."""
        robot = str(UUID(str(lerobot_uuid)))
        with self._transaction() as cur:
            self._lock_robots(cur, [robot])
            cur.execute(
                "SELECT episode_count FROM public.lerobot_episode WHERE lerobot_uuid=%s",
                (robot,),
            )
            if _one(cur.fetchall(), "registered LeRobot")[0] != 0:
                raise ValueError(
                    "This LeRobot has episodes; submit the processed episodes"
                )
            self._complete(cur, [robot])
