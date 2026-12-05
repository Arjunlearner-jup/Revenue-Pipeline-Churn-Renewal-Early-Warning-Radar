from __future__ import annotations

from datetime import date
import os
from pathlib import Path

# Base paths
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
SRC_DIR = BASE_DIR / "src"
OUTPUT_DIR = BASE_DIR / "outputs"
PBIP_DIR = BASE_DIR / "pbip"

# Source Excel workbooks in data/
INPUT_FILES = [
    DATA_DIR / "2009-10_details.xlsx",
    DATA_DIR / "2010-11_details.xlsx",
]

# Output paths
QUARANTINE_CSV_PATH = DATA_DIR / "quarantine_rows.csv"
PDF_REPORT_PATH = OUTPUT_DIR / "revenue_radar_pack.pdf"
SCHEMA_SQL_PATH = BASE_DIR / "schema.sql"
PBIP_PROJECT_NAME = "revenue_radar_engine"

# MySQL connection settings
MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "arjun123")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "revenue_radar_engine")

SQLALCHEMY_DATABASE_URL = (
    f"mysql+pymysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
    "?charset=utf8mb4"
)

# Pipeline, renewal & churn early-warning parameters
SNAPSHOT_DATE = date(2011, 12, 10)
DEFAULT_RENEWAL_CYCLE_DAYS = 90
RENEWAL_HORIZON_DAYS = 60
CHURN_INACTIVE_DAYS = 120
HIGH_RISK_SCORE_THRESHOLD = 65
CRITICAL_RISK_SCORE_THRESHOLD = 85

# Account tier thresholds based on customer gross order value: (tier_name, min_revenue, pipeline_conversion_prob)
ACCOUNT_TIER_RULES: list[tuple[str, float, float]] = [
    ("Strategic", 5000.00, 0.80),
    ("Growth", 1500.00, 0.60),
    ("Standard", 0.00, 0.40),
]


def ensure_directories() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    PBIP_DIR.mkdir(parents=True, exist_ok=True)