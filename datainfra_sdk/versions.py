from psycopg2.extras import Json

from .schema import I, S, check_schema, definitions


def apply(conn, v):
    """Create metadata and physical columns atomically. An exact replay is a no-op."""
    with conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(5432, 20261128)")
        cur.execute(
            "SELECT 1 FROM public.step_key WHERE step_key=%s FOR SHARE", (v.step_key,)
        )
        if len(cur.fetchall()) != 1:
            raise ValueError(
                f"目标环境应有且仅有一条 step_key {v.step_key!r}，请联系管理员"
            )
        if check_schema(cur, v):
            return False
        cur.execute("SELECT 1 FROM public.status_statistic")
        if len(cur.fetchall()) != 1:
            raise ValueError("status_statistic 应恰有一行")
        for table, fields in definitions(v).items():
            additions = []
            for name, dtype, required, default in fields:
                clause = S("ADD COLUMN {} {}").format(I(name), S(dtype))
                if required:
                    clause += S(" NOT NULL DEFAULT ") + S(default)
                additions.append(clause)
            cur.execute(
                S("ALTER TABLE {} {}").format(
                    I("public", table), S(", ").join(additions)
                )
            )
        cur.execute(
            """
            INSERT INTO public.version_info
            (version_key,step_key,version_no,version_note,created_data_columns) VALUES (%s,%s,%s,%s,%s)
        """,
            (
                v.key,
                v.step_key,
                v.version_no,
                v.version_note,
                Json([c.name for c in v.columns]),
            ),
        )
        cur.executemany(
            """
            INSERT INTO public.column_info (column_key,column_name,step_key,version_no,column_note)
            VALUES (%s,%s,%s,%s,%s)
        """,
            [
                (v.physical(c.name), c.name, v.step_key, v.version_no, c.description)
                for c in v.columns
            ],
        )
        return True
