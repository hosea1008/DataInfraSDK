"""Version metadata and physical schema must agree, including on re-application."""

from psycopg2 import sql

I, S = sql.Identifier, sql.SQL


def definitions(v):
    return {
        "status": [(v.key, "boolean", True, "false")],
        "status_statistic": [(v.key, "bigint", True, "0")],
        # The column named exactly like the version in data is the internal processed flag.
        "data": [
            (v.key, "boolean", True, "false"),
            *((v.physical(c.name), c.type, False, None) for c in v.columns),
        ],
    }


def check_schema(cur, v):
    cur.execute(
        """
        SELECT version_key, step_key, version_no, version_note, created_data_columns
        FROM public.version_info WHERE version_key=%s OR (step_key=%s AND version_no=%s)
    """,
        (v.key, v.step_key, v.version_no),
    )
    rows = cur.fetchall()
    expected = [
        (v.key, v.step_key, v.version_no, v.version_note, [c.name for c in v.columns])
    ]
    cur.execute(
        """
        SELECT column_key,column_name,column_note,step_key,version_no FROM public.column_info
        WHERE (step_key=%s AND version_no=%s) OR column_key=ANY(%s)
    """,
        (v.step_key, v.version_no, [v.physical(c.name) for c in v.columns]),
    )
    columns = sorted(cur.fetchall())
    metadata = sorted(
        (v.physical(c.name), c.name, c.description, v.step_key, v.version_no)
        for c in v.columns
    )
    if rows and (rows != expected or columns != metadata):
        raise ValueError(
            f"{v.key} 的版本或结果列元数据与清单不一致：数据库 {rows}, {columns}；清单 {expected}, {metadata}"
        )
    if not rows and columns:
        raise ValueError(f"{v.key} 的结果列元数据已被占用")
    for table, fields in definitions(v).items():
        cur.execute(
            """
            SELECT a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
                   pg_get_expr(d.adbin,d.adrelid)
            FROM pg_attribute a LEFT JOIN pg_attrdef d
              ON (a.attrelid,a.attnum)=(d.adrelid,d.adnum)
            WHERE a.attrelid=%s::regclass AND NOT a.attisdropped AND a.attname=ANY(%s)
        """,
            (f"public.{table}", [f[0] for f in fields]),
        )
        actual = sorted(cur.fetchall())
        if actual != (sorted(fields) if rows else []):
            raise ValueError(
                f"{v.key} 的 public.{table} 列定义冲突：数据库 {actual}；清单 {fields}"
            )
    return bool(rows)
