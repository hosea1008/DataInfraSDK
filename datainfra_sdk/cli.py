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
from .versions import apply, apply_in_transaction

RESULT_TYPES = {
    "text": "文本，例如文件路径、任务名称",
    "boolean": "是或否，例如是否检测到物体",
    "integer": "整数，例如帧数、物体数量",
    "double precision": "小数，例如评分、阈值、时长",
    "jsonb": "列表或结构化记录，例如坐标列表、标注结果",
    "bigint": "大整数，例如可能超过 21 亿的计数",
    "numeric": "精确小数，例如需要精确到分的金额",
    "real": "单精度小数，例如要以 32 位浮点数保存的测量值",
    "uuid": "唯一标识符，例如关联的 episode UUID",
    "timestamp with time zone": "日期和时间，例如带时区的采集时间",
}


def select(prompt, values, *, descriptions=None):
    if not values:
        raise ValueError("没有可以选择的项")
    print(prompt)
    numbered = {str(i): value for i, value in enumerate(values, 1)}
    for number, value in numbered.items():
        label = f"{descriptions[value]}（{value}）" if descriptions else value
        print(f"  {number}. {label}")
    while True:
        answer = input("输入序号：" if descriptions else "输入名称或序号：").strip()
        if not descriptions and answer in values:
            return answer
        if answer in numbered:
            return numbered[answer]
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
        dtype = select(
            f"「{name}」要保存哪种数据？", RESULT_TYPES, descriptions=RESULT_TYPES
        )
        comment = input("列注释（可留空）：").strip()
        columns.append(Column(name, dtype, comment or None))
    return Version(step, number, note, tuple(columns))


def create_and_export(conn, version, directory):
    import fcntl  # Directory locking on the Linux processing servers.

    path = directory / f"{version.key}.json"
    directory.mkdir(parents=True, exist_ok=True)
    # Two environments can share an output directory. Hold the directory lock
    # until the commit or cleanup so a concurrent run cannot adopt a failed export.
    dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    staged_stat = None
    try:
        fcntl.flock(dir_fd, fcntl.LOCK_EX)
        with conn, conn.cursor() as cur:
            created = apply_in_transaction(cur, version)
            if path.exists():
                if Version.load(path) != version:
                    raise ValueError(f"{path} 已有不同定义，请核对或另选输出目录")
            else:
                with NamedTemporaryFile("w", dir=directory, encoding="utf-8") as f:
                    f.write(version.dumps())
                    f.flush()
                    os.fsync(f.fileno())
                    staged_stat = os.fstat(f.fileno())
                    os.link(f.name, path)
        return created, path
    except BaseException:
        # A deferred database constraint can still fail at COMMIT after linking.
        if staged_stat is not None:
            try:
                if os.path.samestat(staged_stat, path.lstat()):
                    path.unlink()
            except FileNotFoundError:
                pass
        raise
    finally:
        os.close(dir_fd)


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
                created, path = create_and_export(conn, version, args.output)
                print(f"版本定义已保存：{path}")
            else:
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
