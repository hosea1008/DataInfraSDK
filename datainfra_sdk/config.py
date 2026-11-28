import json
import os
from pathlib import Path

ENVIRONMENTS = ("test_env", "production_env")


def settings(environment, path=None, *, reader=False):
    if environment not in ENVIRONMENTS:
        raise ValueError(f"请选择 {' 或 '.join(ENVIRONMENTS)}")
    filename = "DBInfo_readonly.json" if reader else "DBInfo.json"
    variable = "DATAINFRA_READER_CONFIG" if reader else "DATAINFRA_CONFIG"
    path = Path(path or os.environ.get(variable) or filename)
    entry = json.loads(path.read_text(encoding="utf-8"))[environment]
    required = ("host", "port", "dbname", "user", "password")
    if not isinstance(entry, dict) or any(k not in entry for k in required):
        raise ValueError(f"{path} 中的 {environment} 连接配置不完整")
    return {**{k: entry[k] for k in required}, "connect_timeout": 8}
