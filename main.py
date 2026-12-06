
from __future__ import annotations

import argparse
import sys

import config
from src.enrich_pipeline_churn import run_enrich_pipeline_churn
from src.ingest import run_ingest
from src.load_mysql import run_load_mysql
from src.report import run_report
from src.scaffold_pbip import run_scaffold_pbip


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the Revenue Pipeline, Churn & Renewal Early-Warning Radar pipeline."
    )

    parser.add_argument(
        "--init-schema",
        action="store_true",
        help="Re-run schema.sql before loading MySQL.",
    )

    parser.add_argument(
        "--skip-mysql",
        action="store_true",
        help="Skip loading data into MySQL.",
    )

    parser.add_argument(
        "--skip-report",
        action="store_true",
        help="Skip generating outputs/revenue_radar_pack.pdf.",
    )

    parser.add_argument(
        "--skip-pbip",
        action="store_true",
        help="Skip scaffolding the Power BI (.pbip) project.",
    )

    return parser.parse_args()


def main() -> int:
    args = parse_args()
    config.ensure_directories()

    # --------------------------------------------------
    # 1. INGEST
    # --------------------------------------------------
    print("=== 1. Ingesting Excel Order Data ===")

    ingest_res = run_ingest()

    print(
        f"Raw={ingest_res.raw_rows_read:,} | "
        f"Clean={ingest_res.clean_rows_count:,} | "
        f"Quarantined={ingest_res.quarantined_rows_count:,}"
    )

    # --------------------------------------------------
    # 2. ENRICH
    # --------------------------------------------------
    print("\n=== 2. Enriching Pipeline, Renewal Radar & Churn Signals ===")

    enrich_res = run_enrich_pipeline_churn(ingest_res)

    print(
        f"dim_customer={len(enrich_res.dim_customer_df):,} | "
        f"fact_revenue_pipeline={len(enrich_res.fact_revenue_pipeline_df):,} | "
        f"fact_renewal_radar={len(enrich_res.fact_renewal_radar_df):,} | "
        f"fact_churn_signals={len(enrich_res.fact_churn_signals_df):,}"
    )

    # --------------------------------------------------
    # 3. MYSQL LOAD
    # --------------------------------------------------
    if not args.skip_mysql:
        print("\n=== 3. Loading MySQL Star Schema ===")

        load_res = run_load_mysql(
            ingest_result=ingest_res,
            enrich_result=enrich_res,
            init_schema=args.init_schema,
        )

        print(
            f"Run #{load_res.run_id} -> "
            f"Accounts={load_res.accounts_scored:,}, "
            f"Quarantine={load_res.quarantine_rows_loaded:,}"
        )

    # --------------------------------------------------
    # 4. EXECUTIVE PDF REPORT
    # --------------------------------------------------
    if not args.skip_report:
        print("\n=== 4. Generating Executive PDF Report ===")

        rep_res = run_report(
            ingest_result=ingest_res,
            enrich_result=enrich_res,
            prefer_mysql=not args.skip_mysql,
        )

        print(f"PDF written to: {rep_res.pdf_path}")

    # --------------------------------------------------
    # 5. POWER BI PBIP GENERATION
    # --------------------------------------------------
    if not args.skip_pbip:
        print("\n=== 5. Scaffolding Power BI (.pbip) Project ===")

        pbip_res = run_scaffold_pbip()

        if isinstance(pbip_res, dict):
            pbip_file = pbip_res.get("pbip_file")
            if pbip_file:
                print(f"PBIP file: {pbip_file}")

    print("\nPipeline finished successfully.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
