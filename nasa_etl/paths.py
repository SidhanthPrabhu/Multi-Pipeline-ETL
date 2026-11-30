"""Paths anchored to the portable project folder, never the caller's username."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / "config/default.yaml"
SCHEMA = ROOT / "sql/schema.sql"
