"""Load project configuration and .env secrets, expanding ${VAR} references."""
import os
from pathlib import Path
import re

import yaml
from .paths import DEFAULT_CONFIG
from .pipelines import ENGINE_SECTIONS, pipeline_target

try:
    from dotenv import load_dotenv
except ImportError:  # .env support is optional
    load_dotenv = None


REFERENCE = re.compile(r"\$\{([A-Za-z_][A-Za-z_0-9]*)\}")


def _expand(obj):
    if isinstance(obj, str):
        if "${" in REFERENCE.sub("", obj):
            raise ValueError("Invalid configuration placeholder. Use ${VARIABLE_NAME}.")
        for name in REFERENCE.findall(obj):
            if name not in os.environ:
                raise ValueError(f"Unset configuration variable ${{{name}}}. Set it in .env or the environment.")
        return os.path.expandvars(obj)
    if isinstance(obj, list):
        return [_expand(i) for i in obj]
    if isinstance(obj, dict):
        return {k: _expand(v) for k, v in obj.items()}
    return obj


def load_config(path=DEFAULT_CONFIG, *, exclude=(), engine=None):
    path = Path(path).resolve()
    with open(path, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)
    if not isinstance(raw, dict):
        raise ValueError(f"Expected a YAML mapping in {path}")
    if engine:
        pipeline_target(engine, raw)
    base = (path.parent / raw.get("project_root", ".")).resolve()
    if load_dotenv:
        load_dotenv(base / ".env")
    os.environ.setdefault("MONGO_URI", "mongodb://localhost:27017")
    for key, value in {"PG_HOST": "localhost", "PG_PORT": "5432", "PG_DATABASE": "etl_logs",
                       "PG_USER": "etl_user"}.items():
        os.environ.setdefault(key, value)
    # Skip every built-in engine section except the requested one. Plugin engines
    # are not built in, so for them nothing extra is skipped beyond `exclude`.
    if not engine:
        exclude = (*exclude, *ENGINE_SECTIONS)
    elif engine not in (raw.get("plugins") or {}):
        exclude = (*exclude, *(name for name in ENGINE_SECTIONS if name != engine))
    cfg = _expand({key: value for key, value in raw.items() if key not in exclude})
    cfg["_base_dir"] = str(base)
    return cfg
