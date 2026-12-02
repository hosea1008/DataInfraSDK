"""Integration: set SDK_TEST_ADMIN_CONFIG and SDK_TEST_READER_CONFIG for a test cluster.
Only disposable databases created by this suite receive DDL or test data.
"""

import importlib
import json
import multiprocessing
import os
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import psycopg2
from psycopg2 import sql

from datainfra_sdk.cli import create_and_export
from datainfra_sdk.config import settings
from datainfra_sdk.definition import Column, Version

ROOT = Path(__file__).resolve().parents[1]

# Mirrors the relevant Infra columns, including test installations without indexes.
BASE = """
CREATE TABLE step_key(step_key text);
CREATE TABLE version_info(version_key text,step_key text,version_no text,version_note text,
                          created_data_columns jsonb NOT NULL DEFAULT '[]'::jsonb,create_time timestamptz default now());
CREATE TABLE column_info(column_key text,column_name text,step_key text,version_no text,
                         column_note text,create_time timestamptz default now());
CREATE TABLE status(lerobot_uuid uuid,lerobot_path text,dataset_name text,register_finish bool);
CREATE TABLE lerobot_episode(lerobot_uuid uuid,episode_count int,episodes_uuid_list jsonb);
CREATE TABLE data(episode_uuid uuid,lerobot_uuid uuid,lerobot_path text,in_lerobot_episode_id integer NOT NULL);
CREATE TABLE status_statistic(register_finish bigint);
INSERT INTO status_statistic VALUES (1);
INSERT INTO step_key VALUES ('quality');
"""


def worker(module, writer, reader, pairs):
    with importlib.import_module(module).Client(
        "test_env", config=writer, reader_config=reader
    ) as sdk:
        sdk.submit_many(pairs)


class DefinitionTests(unittest.TestCase):
    def test_names_types(self):
        self.assertEqual(Column("a", "FLOAT8").type, "double precision")
        with self.assertRaises(ValueError):
            Version("过" * 20, "123", None, ())
        with self.assertRaises(ValueError):
            Column("x", "unrecognized")
        with self.assertRaises(ValueError):
            Version("step", "a", None, (Column("a", "bool"), Column("a", "text")))


@unittest.skipUnless(
    os.environ.get("SDK_TEST_ADMIN_CONFIG")
    and os.environ.get("SDK_TEST_READER_CONFIG"),
    "requires disposable-database access on a test cluster",
)
class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.stack = ExitStack()
        cls.addClassCleanup(cls.stack.close)
        cls.work = Path(cls.stack.enter_context(tempfile.TemporaryDirectory()))
        admin = settings("test_env", os.environ["SDK_TEST_ADMIN_CONFIG"])
        reader = settings("test_env", os.environ["SDK_TEST_READER_CONFIG"], reader=True)
        host = cls.stack.enter_context(closing(psycopg2.connect(**admin)))
        host.autocommit = True
        admin_configs, reader_configs = {}, {}
        for env in ("test_env", "production_env"):
            name = f"sdk_test_{uuid4().hex}"
            with host.cursor() as cur:
                cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
            cls.stack.callback(cls.drop_db, host, name)
            admin_configs[env] = {**admin, "dbname": name}
            reader_configs[env] = {**reader, "dbname": name}
            with (
                closing(psycopg2.connect(**admin_configs[env])) as db,
                db,
                db.cursor() as cur,
            ):
                cur.execute(BASE)
                cur.execute(
                    sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {}").format(
                        sql.Identifier(reader["user"])
                    )
                )
        cls.cfg, cls.ro = cls.work / "admin.json", cls.work / "reader.json"
        cls.cfg.write_text(json.dumps(admin_configs))
        cls.ro.write_text(json.dumps(reader_configs))
        cls.admin = admin_configs["test_env"]

    @staticmethod
    def drop_db(host, name):
        with host.cursor() as cur:
            cur.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))

    def cli(self, script, *args, stdin=""):
        return subprocess.run(
            [sys.executable, str(ROOT / script), *args],
            input=stdin,
            cwd=self.work,
            capture_output=True,
            text=True,
            check=True,
        ).stdout

    def seed(self, episodes, *, expected=None):
        robot = str(uuid4())
        path = "/data/" + robot
        with closing(psycopg2.connect(**self.admin)) as db, db, db.cursor() as cur:
            cur.execute(
                "INSERT INTO status (lerobot_uuid,lerobot_path,dataset_name,register_finish) "
                "VALUES (%s,%s,'sample',true)",
                (robot, path),
            )
            cur.execute(
                "INSERT INTO lerobot_episode VALUES (%s,%s,%s)",
                (
                    robot,
                    len(episodes),
                    json.dumps(episodes if expected is None else expected),
                ),
            )
            cur.executemany(
                "INSERT INTO data (episode_uuid,lerobot_uuid,lerobot_path,in_lerobot_episode_id) "
                "VALUES (%s,%s,%s,%s)",
                [(ep, robot, path, i) for i, ep in enumerate(episodes)],
            )
        return robot, path

    def test_create_failures_roll_back_files_and_database(self):
        output = self.work / "failed_versions"
        output.mkdir()
        number = "rollback"
        key = f"s_quality_v_{number}"
        path = output / f"{key}.json"
        stdin = f"test_env\nquality\n{number}\nnote\nscore\n4\n\n\n"

        def check_rollback(existing=None):
            if existing is None:
                self.assertEqual(list(output.iterdir()), [])
            else:
                self.assertEqual(list(output.iterdir()), [path])
                self.assertEqual(path.read_bytes(), existing)
            with closing(psycopg2.connect(**self.admin)) as conn, conn.cursor() as cur:
                cur.execute("SELECT 1 FROM version_info WHERE version_key=%s", (key,))
                self.assertEqual(cur.fetchall(), [])
                cur.execute("SELECT 1 FROM column_info WHERE version_no=%s", (number,))
                self.assertEqual(cur.fetchall(), [])
                cur.execute(
                    """
                    SELECT 1 FROM information_schema.columns WHERE table_schema='public'
                    AND table_name IN ('status','status_statistic','data') AND column_name=ANY(%s)
                """,
                    ([key, key + "_c_score"],),
                )
                self.assertEqual(cur.fetchall(), [])

        def expect_failure(user_input, error, existing=None):
            with self.assertRaises(subprocess.CalledProcessError) as result:
                self.cli(
                    "create_version.py",
                    "--config",
                    self.cfg,
                    "--output",
                    output,
                    stdin=user_input,
                )
            self.assertIn(error, result.exception.stderr)
            check_rollback(existing)

        version = Version(
            "quality", number, "note", (Column("score", "double precision"),)
        )
        with (
            closing(psycopg2.connect(**self.admin)) as conn,
            patch("datainfra_sdk.cli.os.link", side_effect=OSError("export failed")),
            self.assertRaisesRegex(OSError, "export failed"),
        ):
            create_and_export(conn, version, output)
        check_rollback()
        expect_failure(stdin.replace("score", "bad name"), "名称")
        expect_failure(stdin.split("score")[0], "已取消")
        # Output collision after successful DDL must roll the DDL back.
        original = b'{"format": 1, "step_key": "quality", "version_no": "other", "version_note": null, "columns": []}'
        path.write_bytes(original)
        expect_failure(stdin, "已有不同定义", original)
        path.unlink()

        with (
            closing(psycopg2.connect(**self.admin)) as conn,
            conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                "ALTER TABLE column_info ADD CONSTRAINT reject_score "
                "CHECK (version_no <> 'rollback')"
            )
        expect_failure(stdin, "reject_score")
        with (
            closing(psycopg2.connect(**self.admin)) as conn,
            conn,
            conn.cursor() as cur,
        ):
            cur.execute("ALTER TABLE column_info DROP CONSTRAINT reject_score")
            # The final link succeeds before this constraint rejects COMMIT.
            cur.execute("""
                CREATE FUNCTION reject_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'deferred test failure'; END $$;
                CREATE CONSTRAINT TRIGGER reject_rollback AFTER INSERT ON version_info
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.version_no='rollback')
                EXECUTE FUNCTION reject_rollback();
            """)
        expect_failure(stdin, "deferred test failure")
        existing = version.dumps().encode()
        path.write_bytes(existing)
        expect_failure(stdin, "deferred test failure", existing)

    def test_end_to_end(self):
        output = self.cli(
            "create_version.py",
            "--config",
            self.cfg,
            stdin="test_env\nquality\nrc-1\nquality run\nscore\n99\n4\nscore\ntag\n5\n\n\n",
        )
        manifest = self.work / "versions/s_quality_v_rc-1.json"
        self.assertIn("无效选择", output)
        self.assertIn("小数，例如评分、阈值、时长（double precision）", output)
        self.assertEqual(
            [c.type for c in Version.load(manifest).columns],
            ["double precision", "jsonb"],
        )
        for env in ("test_env", "production_env", "production_env"):
            self.cli(
                "apply_version.py", manifest, "--config", self.cfg, stdin=env + "\n"
            )
        conflict = self.work / "conflict.json"
        conflict.write_text(
            manifest.read_text().replace('"quality run"', '"different definition"')
        )
        with self.assertRaises(subprocess.CalledProcessError):
            self.cli(
                "apply_version.py", conflict, "--config", self.cfg, stdin="test_env\n"
            )
        self.cli("generate_sdk.py", manifest)
        (package,) = (self.work / "generated").iterdir()
        sys.path.insert(0, str(package))
        self.addCleanup(sys.path.remove, str(package))
        Client = importlib.import_module(package.name).Client
        with Client("production_env", config=self.cfg, reader_config=self.ro) as other:
            self.assertEqual(list(other.ready()), [])
        episodes = [str(uuid4()) for _ in range(5)]
        robot, path = self.seed(episodes)
        with Client("test_env", config=self.cfg, reader_config=self.ro) as client:
            with client.readonly() as conn, conn.cursor() as cur:
                with self.assertRaises(psycopg2.Error):
                    cur.execute("DELETE FROM public.status")
                conn.rollback()
            self.assertEqual(
                next(client.ready(page_size=1))["episodes_uuid_list"], episodes
            )
            with self.assertRaises(ValueError):
                list(client.ready(["missing"]))
            client.save_partial(episodes[0], {"score": 3})
            # Checkpoint all episodes in one batch, including both locator forms.
            client.save_partial_many([])
            client.save_partial_many(
                (
                    (ep if i % 2 == 0 else (path, i), {"tag": {"i": i}})
                    for i, ep in enumerate(episodes)
                )
            )
            self.assertEqual(client.pending_episodes(robot), episodes)
            with client.readonly() as conn, conn.cursor() as cur:
                cur.execute(
                    'SELECT "s_quality_v_rc-1_c_tag" FROM data ORDER BY in_lerobot_episode_id'
                )
                self.assertEqual(
                    [tag for (tag,) in cur], [{"i": i} for i in range(len(episodes))]
                )
                cur.execute('SELECT "s_quality_v_rc-1" FROM status')
                self.assertEqual(cur.fetchall(), [(False,)])
                cur.execute('SELECT "s_quality_v_rc-1" FROM status_statistic')
                self.assertEqual(cur.fetchall(), [(0,)])
            client.submit((path, 0), {"tag": {"quality": True}})
            client.save_partial_many(
                [((path, 0), {"score": 3}), (episodes[1], {"score": 4})]
            )
            with self.assertRaises(ValueError):
                client.save_partial_many(
                    [(episodes[1], {"tag": None}), (episodes[0], {"score": -1})]
                )
            with client.readonly() as conn, conn.cursor() as cur:
                cur.execute(
                    'SELECT "s_quality_v_rc-1_c_tag" FROM data WHERE episode_uuid=%s',
                    (episodes[1],),
                )
                self.assertEqual(cur.fetchone(), ({"i": 1},))
            client.submit(episodes[0], {"score": 3})
            client.submit(episodes[1])
            self.assertEqual(client.pending_episodes(robot), episodes[2:])
            self.assertEqual([r["lerobot_uuid"] for r in client.ready()], [robot])
            with self.assertRaises(ValueError):
                client.submit_many(
                    [(episodes[2], {"score": 8}), (episodes[0], {"score": -1})]
                )
            with self.assertRaises(ValueError):
                client.submit(episodes[2], {"lerobot_path": "outside"})
            with self.assertRaises(ValueError):
                client.submit(str(uuid4()))
            with self.assertRaises(ValueError):
                client.submit_many([(episodes[3], {}), ((path, 3), {})])
            # Independent processes race on overlapping batches with identical outputs.
            pairs = [(ep, {"score": i}) for i, ep in enumerate(episodes[2:])]
            with ProcessPoolExecutor(
                3, mp_context=multiprocessing.get_context("spawn")
            ) as workers:
                futures = [
                    workers.submit(worker, package.name, self.cfg, self.ro, batch)
                    for batch in (pairs[:2], pairs[1:], pairs)
                ]
                for future in futures:
                    future.result(timeout=30)
            with ThreadPoolExecutor(5) as threads:
                list(threads.map(lambda _: client.submit_many(pairs), range(8)))
            self.assertEqual(list(client.ready()), [])
            empty, _ = self.seed([])
            client.submit_empty_lerobot(empty)
            client.submit_empty_lerobot(empty)
            broken = [str(uuid4())]
            self.seed(broken, expected=[str(uuid4())])
            with self.assertRaises(ValueError):
                client.submit(broken[0], {"score": 12})
            with client.readonly() as conn, conn.cursor() as cur:
                cur.execute('SELECT "s_quality_v_rc-1" FROM public.status_statistic')
                self.assertEqual(cur.fetchall(), [(2,)])
                cur.execute(
                    'SELECT "s_quality_v_rc-1","s_quality_v_rc-1_c_score" FROM public.data '
                    "WHERE episode_uuid=%s",
                    (broken[0],),
                )
                self.assertEqual(cur.fetchone(), (False, None))
        # A zero-output downstream version consumes only the completed upstream rows.
        self.cli(
            "create_version.py",
            "--config",
            self.cfg,
            stdin="test_env\nquality\nnext\n\n\n",
        )
        second = self.work / "versions/s_quality_v_next.json"
        self.cli("generate_sdk.py", second, "--output", self.work / "next")
        (pkg,) = (self.work / "next").iterdir()
        sys.path.insert(0, str(pkg))
        self.addCleanup(sys.path.remove, str(pkg))
        with importlib.import_module(pkg.name).Client(
            "test_env", config=self.cfg, reader_config=self.ro
        ) as sdk:
            self.assertEqual(
                {
                    r["lerobot_uuid"]
                    for r in sdk.ready(["s_quality_v_rc-1"], page_size=1)
                },
                {empty, robot},
            )
            sdk.submit_many([(ep, {}) for ep in episodes])
            self.assertEqual(
                [r["lerobot_uuid"] for r in sdk.ready(["s_quality_v_rc-1"])], [empty]
            )
