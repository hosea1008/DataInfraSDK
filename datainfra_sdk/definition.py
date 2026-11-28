"""Portable version definitions. Every physical SQL identifier is derived here."""

import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path

TYPES = {
    "text": "text",
    "bool": "boolean",
    "boolean": "boolean",
    "int": "integer",
    "int4": "integer",
    "integer": "integer",
    "int8": "bigint",
    "bigint": "bigint",
    "float": "double precision",
    "float8": "double precision",
    "double precision": "double precision",
    "float4": "real",
    "real": "real",
    "jsonb": "jsonb",
    "numeric": "numeric",
    "uuid": "uuid",
    "timestamptz": "timestamp with time zone",
    "timestamp with time zone": "timestamp with time zone",
}


def component(value):
    if not isinstance(value, str) or not re.fullmatch(r"[\w.-]+", value):
        raise ValueError(f"名称 {value!r} 仅支持字母、数字、下划线、点和连字符")
    return value


def check_note(value):
    if value is not None and (not isinstance(value, str) or "\0" in value):
        raise ValueError("备注必须是文本或 null")


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    note: str | None = None

    def __post_init__(self):
        component(self.name)
        check_note(self.note)
        dtype = TYPES.get(self.type.strip().lower())
        if dtype is None:
            raise ValueError(
                f"不支持的结果类型 {self.type!r}。支持 {', '.join(sorted(set(TYPES.values())))}"
            )
        object.__setattr__(self, "type", dtype)

    @property
    def description(self):
        return f"[{self.type}] {self.note or ''}".rstrip()


@dataclass(frozen=True)
class Version:
    step_key: str
    version_no: str
    version_note: str | None
    columns: tuple[Column, ...]

    def __post_init__(self):
        component(self.step_key)
        component(self.version_no)
        check_note(self.version_note)
        if len({c.name for c in self.columns}) != len(self.columns):
            raise ValueError("结果列重名")
        for name in (self.key, *(self.physical(c.name) for c in self.columns)):
            if len(name.encode("utf-8")) > 63:
                raise ValueError(f"物理列名超过 PostgreSQL 的 63 字节上限：{name}")

    @property
    def key(self):
        return f"s_{self.step_key}_v_{self.version_no}"

    def physical(self, name):
        return f"{self.key}_c_{name}"

    def dumps(self):
        return (
            json.dumps({"format": 1, **asdict(self)}, ensure_ascii=False, indent=2)
            + "\n"
        )

    @classmethod
    def load(cls, path):
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict) or raw.pop("format", None) != 1:
            raise ValueError("不支持的版本清单格式")
        try:
            return cls(**{**raw, "columns": tuple(Column(**c) for c in raw["columns"])})
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError(f"版本清单字段无效：{exc}") from exc
