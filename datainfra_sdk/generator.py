"""Build a self-contained, pip-installable Python package with a pinned manifest."""

import hashlib
import re
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory


def generate(version, output):
    slug = re.sub(r"[^a-z0-9]+", "_", version.key.lower()).strip("_")[:48]
    digest = hashlib.sha256(version.key.encode()).hexdigest()[:10]
    module = f"datainfra_{slug}_{digest}"
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    target = output / module
    source = Path(__file__).parent
    with TemporaryDirectory(dir=output) as temp:
        root = Path(temp) / module
        package = root / module
        package.mkdir(parents=True)
        for name in ("definition.py", "config.py", "schema.py", "runtime.py"):
            shutil.copyfile(source / name, package / name)
        (package / "version.json").write_text(version.dumps(), encoding="utf-8")
        (package / "__init__.py").write_text(
            '''"""Client for the database version described by version.json."""
from pathlib import Path
from .definition import Version
from .runtime import _VersionClient

_VERSION = Version.load(Path(__file__).with_name("version.json"))


class Client(_VersionClient):
    """Open the pinned version in test_env or production_env using external credentials."""

    def __init__(self, environment, *, config=None, reader_config=None, pool_size=4):
        super().__init__(_VERSION, environment, config=config,
                         reader_config=reader_config, pool_size=pool_size)
''',
            encoding="utf-8",
        )
        (root / "pyproject.toml").write_text(
            f'''[build-system]
requires = ["setuptools>=61"]
build-backend = "setuptools.build_meta"

[project]
name = "{module.replace("_", "-")}"
version = "0.1.0+{hashlib.sha256(version.dumps().encode()).hexdigest()[:12]}"
requires-python = ">=3.10"
dependencies = ["psycopg2-binary>=2.9,<3"]

[tool.setuptools.package-data]
{module} = ["version.json", "AGENTS.md"]
''',
            encoding="utf-8",
        )
        guide = (
            (source / "AGENT_GUIDE.md")
            .read_text(encoding="utf-8")
            .replace("YOUR_GENERATED_MODULE", module)
        )
        header = [
            f"# {version.key}",
            "",
            f"Python import: `from {module} import Client`",
            "",
            "### Results accepted by this version",
            "",
        ]
        header.extend(
            f"- `{c.name}` ({c.type}) — {c.note or ''}" for c in version.columns
        )
        if not version.columns:
            header.append("This version records processing completion only.")
        manual = "\n".join(header) + "\n\n" + guide
        (root / "README.md").write_text(manual, encoding="utf-8")
        (package / "AGENTS.md").write_text(manual, encoding="utf-8")
        # A non-empty existing output is never overwritten.
        root.rename(target)
    return target
