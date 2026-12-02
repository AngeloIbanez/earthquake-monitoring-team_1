"""Shared project paths for local runs and Docker containers."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
LAKES_DIR = DATA_DIR / "lakes"
BRONZE_DIR = LAKES_DIR / "bronze"
SILVER_DIR = LAKES_DIR / "silver"
GOLD_DIR = LAKES_DIR / "gold"
RAW_DIR = DATA_DIR / "raw"
SOURCE_CONFIG = PROJECT_ROOT / "src" / "settings" / "sources.yaml"
SCHEMA_PATH = PROJECT_ROOT / "scripts" / "sql" / "schema.sql"
SAMPLES_DIR = PROJECT_ROOT / "docs" / "workshops" / "workshop_1" / "samples"
