from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

import config
from src.enrich_pipeline_churn import EnrichPipelineChurnResult, run_enrich_pipeline_churn
from src.ingest import IngestResult, run_ingest


@dataclass
class LoadMySQLResult:
    run_id: int | None
    accounts_scored: int
    quarantine_rows_loaded: int


REQUIRED_TABLES: list[str] = [
    "dim_date",
    "dim_account_tier",
    "dim_customer",
    "fact_revenue_pipeline",
    "fact_renewal_radar",
    "fact_churn_signals",
    "quarantine_rows",
    "pipeline_run_log",
]


def get_mysql_engine(create_db_if_missing: bool = True) -> Engine:
    if create_db_if_missing:
        server_url = (
            f"mysql+pymysql://{config.MYSQL_USER}:{config.MYSQL_PASSWORD}"
            f"@{config.MYSQL_HOST}:{config.MYSQL_PORT}/?charset=utf8mb4"
        )
        server_engine = create_engine(server_url, pool_pre_ping=True)
        with server_engine.begin() as conn:
            conn.execute(
                text(
                    f"CREATE DATABASE IF NOT EXISTS `{config.MYSQL_DATABASE}` "
                    "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
                )
            )
        server_engine.dispose()

    return create_engine(config.SQLALCHEMY_DATABASE_URL, pool_pre_ping=True)


def _tables_exist(engine: Engine, required_tables: list[str]) -> bool:
    placeholders = ", ".join(f":t{i}" for i in range(len(required_tables)))
    params: dict[str, Any] = {f"t{i}": name for i, name in enumerate(required_tables)}
    params["db"] = config.MYSQL_DATABASE
    sql = text(
        f"""
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = :db
          AND table_name IN ({placeholders})
        """
    )
    with engine.connect() as conn:
        found = conn.execute(sql, params).scalar() or 0
    return int(found) == len(required_tables)


def ensure_schema(engine: Engine) -> None:
    if not config.SCHEMA_SQL_PATH.exists():
        raise FileNotFoundError(f"schema.sql not found at {config.SCHEMA_SQL_PATH}")

    sql_text = config.SCHEMA_SQL_PATH.read_text(encoding="utf-8-sig")
    statements = [stmt.strip() for stmt in sql_text.split(";") if stmt.strip()]

    with engine.begin() as conn:
        for stmt in statements:
            upper = stmt.lstrip().upper()
            if upper.startswith("CREATE DATABASE") or upper.startswith("USE "):
                continue
            conn.execute(text(stmt))


def _prepare_df(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=columns)
    out = df.copy()
    for col in columns:
        if col not in out.columns:
            out[col] = None
    out = out[columns]
    return out.astype(object).where(pd.notna(out), None)


def _insert_dataframe(conn: Any, table_name: str, df: pd.DataFrame, columns: list[str]) -> int:
    prepared = _prepare_df(df, columns)
    if prepared.empty:
        return 0
    records = prepared.to_dict(orient="records")
    col_list = ", ".join(f"`{c}`" for c in columns)
    param_list = ", ".join(f":{c}" for c in columns)
    sql = text(f"INSERT INTO `{table_name}` ({col_list}) VALUES ({param_list})")
    conn.execute(sql, records)
    return len(records)


def run_load_mysql(
    ingest_result: IngestResult,
    enrich_result: EnrichPipelineChurnResult,
    status_message: str = "COMPLETED",
    init_schema: bool = False,
) -> LoadMySQLResult:
    started_at = datetime.now()
    engine = get_mysql_engine(create_db_if_missing=True)

    if init_schema or not _tables_exist(engine, REQUIRED_TABLES):
        ensure_schema(engine)

    dim_date_cols = [
        "date_key",
        "full_date",
        "year_num",
        "quarter_num",
        "month_num",
        "month_name",
        "year_month",
        "week_of_year",
        "day_of_week",
        "day_name",
        "is_weekend",
    ]
    dim_tier_cols = [
        "tier_name",
        "min_revenue",
        "base_conversion_prob",
    ]
    dim_customer_cols = [
        "customer_id",
        "country",
        "account_tier",
        "first_order_date",
        "first_order_date_key",
        "last_order_date",
        "last_order_date_key",
        "total_orders",
        "total_units",
        "total_revenue",
        "avg_order_value",
        "expected_cadence_days",
    ]
    frp_cols = [
        "opportunity_id",
        "customer_id",
        "country",
        "account_tier",
        "pipeline_stage",
        "projected_close_date",
        "projected_close_date_key",
        "estimated_deal_value",
        "win_probability",
        "weighted_pipeline_value",
        "days_since_last_order",
    ]
    frr_cols = [
        "renewal_id",
        "customer_id",
        "country",
        "account_tier",
        "last_order_date",
        "expected_renewal_date",
        "renewal_date_key",
        "days_to_renewal",
        "expected_renewal_value",
        "renewal_health_status",
        "early_warning_flag",
    ]
    fcs_cols = [
        "customer_id",
        "country",
        "account_tier",
        "days_since_last_order",
        "expected_cadence_days",
        "cadence_ratio",
        "recent_vs_prior_spend_delta",
        "churn_risk_score",
        "churn_risk_tier",
        "early_warning_reason",
    ]
    quarantine_cols = [
        "source_file",
        "source_row_num",
        "raw_invoice",
        "raw_stock_code",
        "raw_description",
        "raw_quantity",
        "raw_invoice_date",
        "raw_price",
        "raw_customer_id",
        "raw_country",
        "quarantine_stage",
        "quarantine_reason",
    ]

    fcs_df = enrich_result.fact_churn_signals_df
    accounts_scored = int(len(fcs_df))

    with engine.begin() as conn:
        conn.execute(text("SET FOREIGN_KEY_CHECKS = 0"))
        for tbl in [
            "fact_churn_signals",
            "fact_renewal_radar",
            "fact_revenue_pipeline",
            "quarantine_rows",
            "dim_customer",
            "dim_account_tier",
            "dim_date",
        ]:
            conn.execute(text(f"TRUNCATE TABLE `{tbl}`"))
        conn.execute(text("SET FOREIGN_KEY_CHECKS = 1"))

        _insert_dataframe(conn, "dim_date", enrich_result.dim_date_df, dim_date_cols)
        _insert_dataframe(conn, "dim_account_tier", enrich_result.dim_account_tier_df, dim_tier_cols)
        _insert_dataframe(conn, "dim_customer", enrich_result.dim_customer_df, dim_customer_cols)
        _insert_dataframe(conn, "fact_revenue_pipeline", enrich_result.fact_revenue_pipeline_df, frp_cols)
        _insert_dataframe(conn, "fact_renewal_radar", enrich_result.fact_renewal_radar_df, frr_cols)
        _insert_dataframe(conn, "fact_churn_signals", enrich_result.fact_churn_signals_df, fcs_cols)
        q_loaded = _insert_dataframe(conn, "quarantine_rows", ingest_result.quarantine_df, quarantine_cols)

        completed_at = datetime.now()
        conn.execute(
            text(
                """
                INSERT INTO pipeline_run_log (
                    run_started_at,
                    run_completed_at,
                    snapshot_date,
                    raw_rows_read,
                    clean_rows_used,
                    quarantined_rows_count,
                    accounts_scored,
                    status_message
                ) VALUES (
                    :run_started_at,
                    :run_completed_at,
                    :snapshot_date,
                    :raw_rows_read,
                    :clean_rows_used,
                    :quarantined_rows_count,
                    :accounts_scored,
                    :status_message
                )
                """
            ),
            {
                "run_started_at": started_at,
                "run_completed_at": completed_at,
                "snapshot_date": config.SNAPSHOT_DATE,
                "raw_rows_read": ingest_result.raw_rows_read,
                "clean_rows_used": ingest_result.clean_rows_count,
                "quarantined_rows_count": q_loaded,
                "accounts_scored": accounts_scored,
                "status_message": status_message[:255],
            },
        )
        run_id_val = conn.execute(text("SELECT LAST_INSERT_ID()")).scalar()

    engine.dispose()

    return LoadMySQLResult(
        run_id=int(run_id_val) if run_id_val is not None else None,
        accounts_scored=accounts_scored,
        quarantine_rows_loaded=q_loaded,
    )


if __name__ == "__main__":
    ing = run_ingest()
    enr = run_enrich_pipeline_churn(ing)
    res = run_load_mysql(ing, enr, init_schema=True)
    print(
        f"Run #{res.run_id} loaded -> accounts={res.accounts_scored:,}, "
        f"quarantine={res.quarantine_rows_loaded:,}"
    )