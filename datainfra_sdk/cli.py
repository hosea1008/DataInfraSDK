import argparse
import os
import sys
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile

import psycopg2

from .config import ENVIRONMENTS, settings
from .definition import Column, Version
from .generator import generate
from .versions import apply


def select(prompt, values):
    if not values:
        raise ValueError("没有可以选择的项")
    print(prompt)
    for i, value in enumerate(values, 1):
        print(f"  {i}. {value}")
    while True:
        answer = input("输入名称或序号：").strip()
        if answer in values:
            return answer
        if answer in {str(n) for n in range(1, len(values) + 1)}:
            return values[int(answer) - 1]
        print("无效选择，请重新输入。")


def prompt_version(conn):
    with conn, conn.cursor() as cur:
        cur.execute("SELECT step_key FROM public.step_key ORDER BY step_key")
        steps = [r[0] for r in cur]
    step = select("请选择已有的 step_key：", steps)
    number = input("版本号（可使用非数字版本号）：").strip()
    note = input("版本备注（可留空）：").strip() or None
    columns = []
    while name := input("结果列名（留空结束添加）：").strip():
        dtype = input("PostgreSQL 类型（例如 text、bool、float8、jsonb）：").strip()
        comment = input("列注释（可留空）：").strip()
        columns.append(Column(name, dtype, comment or None))
    return Version(step, number, note, tuple(columns))


def export(version, directory):
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{version.key}.json"
    # Publish a complete file without replacing a different definition.
    with NamedTemporaryFile("w", dir=directory, encoding="utf-8", delete=False) as f:
        temp = Path(f.name)
        try:
            f.write(version.dumps())
            f.flush()
            try:
                os.link(temp, path)
            except FileExistsError:
                if Version.load(path) != version:
                    raise ValueError(f"{path} 已有不同定义，请核对或另选输出目录")
        finally:
            temp.unlink()
    return path


def run(command):
    parser = argparse.ArgumentParser()
    if command != "create":
        parser.add_argument("manifest", type=Path, help="版本 JSON 文件")
    if command != "generate":
        parser.add_argument("--config", type=Path, help="写配置文件，默认 DBInfo.json")
    if command != "apply":
        parser.add_argument(
            "--output",
            type=Path,
            default=Path("versions" if command == "create" else "generated"),
        )
    args = parser.parse_args()
    try:
        version = None if command == "create" else Version.load(args.manifest)
        if command == "generate":
            print(f"已生成独立 Python 包：{generate(version, args.output)}")
            return 0
        env = select("请选择数据库环境：", ENVIRONMENTS)
        with closing(psycopg2.connect(**settings(env, args.config))) as conn:
            if command == "create":
                version = prompt_version(conn)
                path = export(version, args.output)
                print(f"版本定义已保存：{path}")
            created = apply(conn, version)
            print(
                f"{env} 版本 {version.key} "
                + ("已创建。" if created else "已存在，定义一致。")
            )
        return 0
    except (EOFError, KeyboardInterrupt):
        print("\n已取消。", file=sys.stderr)
        return 130
    except (OSError, KeyError, ValueError, psycopg2.Error) as exc:
        print(f"操作失败：{exc}", file=sys.stderr)
        return 1
