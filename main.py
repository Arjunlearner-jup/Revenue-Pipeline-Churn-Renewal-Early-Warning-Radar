from __future__ import annotations

import argparse
import sys

import sys
import argparse
import traceback

import config

from src.ingest import run_ingest
from src.enrich_finance import run_enrich_finance
from src.reconcile_payouts import run_reconcile_payouts
from src.load_mysql import run_load_mysql


# --------------------------------------------------
# COMMAND-LINE ARGUMENTS
# --------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(
        description="Automated Cash-Flow, AR Aging & Payout Reconciliation System"
    )

    parser.add_argument(
        "--init-schema",
        action="store_true",
        help="Drop and recreate MySQL tables and views.",
    )

    parser.add_argument(
        "--skip-mysql",
        action="store_true",
        help="Skip loading data into MySQL.",
    )

    return parser.parse_args()


# --------------------------------------------------
# MAIN PIPELINE
# --------------------------------------------------

def main() -> int:

    args = parse_args()

    try:

        config.ensure_directories()

        # --------------------------------------------------
        # 1. INGEST RAW DATA
        # --------------------------------------------------

        print("\n=== 1. INGESTING RAW RETAIL DATA ===")

        ingest_res = run_ingest()

        print(
            f"Raw rows:        {ingest_res.raw_rows_read:,}\n"
            f"Clean rows:      {ingest_res.clean_rows_count:,}\n"
            f"Quarantined:     {ingest_res.quarantined_rows_count:,}"
        )

        # --------------------------------------------------
        # 2. ENRICH FINANCIAL DATA
        # --------------------------------------------------

        print("\n=== 2. ENRICHING FINANCIAL DATA ===")

        enrich_res = run_enrich_finance(ingest_res)

        print(
            f"Customers:       {len(enrich_res.dim_customer_df):,}\n"
            f"Dates:           {len(enrich_res.dim_date_df):,}\n"
            f"AR invoices:     {len(enrich_res.fact_ar_invoices_df):,}\n"
            f"Cash-flow rows:  {len(enrich_res.fact_cashflow_forecast_df):,}"
        )

        # --------------------------------------------------
        # 3. RECONCILE PAYOUTS
        # --------------------------------------------------

        print("\n=== 3. RECONCILING PAYOUTS ===")

        reconcile_res = run_reconcile_payouts(enrich_res)

        po_df = reconcile_res.fact_payout_reconciliation_df

        status_counts = (
            po_df["recon_status"].value_counts().to_dict()
            if not po_df.empty
            else {}
        )

        print(f"Payout batches: {len(po_df):,}")

        print(
            f"Reconciliation statuses: {status_counts}"
        )

        # --------------------------------------------------
        # 4. LOAD MYSQL
        # --------------------------------------------------

        if not args.skip_mysql:

            print("\n=== 4. LOADING MYSQL STAR SCHEMA ===")

            load_res = run_load_mysql(
                ingest_result=ingest_res,
                enrich_result=enrich_res,
                reconcile_result=reconcile_res,
                status_message="COMPLETED",
                init_schema=args.init_schema,
            )

            print(
                f"\nMySQL load completed.\n"
                f"Run ID:          {load_res.run_id}\n"
                f"AR invoices:     {load_res.ar_invoices_loaded:,}\n"
                f"Payout batches:  {load_res.payout_batches_loaded:,}\n"
                f"Quarantine rows: {load_res.quarantine_rows_loaded:,}"
            )

        else:

            print("\nMySQL loading skipped.")

        # --------------------------------------------------
        # 5. PIPELINE COMPLETION
        # --------------------------------------------------

        print("\n========================================")
        print("PIPELINE COMPLETED SUCCESSFULLY")
        print("========================================")

        print("Ingestion:             PASS")
        print("Financial enrichment:  PASS")
        print("Payout reconciliation:  PASS")

        if args.skip_mysql:
            print("MySQL loading:          SKIPPED")
        else:
            print("MySQL loading:          PASS")

        print(
            "\nIndependent financial validation "
            "is not executed by this pipeline."
        )

        return 0

    except Exception as exc:

        print("\n========================================")
        print("PIPELINE FAILED")
        print("========================================")

        print(f"Error: {exc}")

        traceback.print_exc()

        return 1


# --------------------------------------------------
# ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":
    sys.exit(main())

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

    print("=== 1. Ingesting Excel Order Data ===")
    ingest_res = run_ingest()
    print(
        f"Raw={ingest_res.raw_rows_read:,} | Clean={ingest_res.clean_rows_count:,} | "
        f"Quarantined={ingest_res.quarantined_rows_count:,}"
    )

    print("\n=== 2. Enriching Pipeline, Renewal Radar & Churn Signals ===")
    enrich_res = run_enrich_pipeline_churn(ingest_res)
    print(
        f"dim_customer={len(enrich_res.dim_customer_df):,} | "
        f"fact_revenue_pipeline={len(enrich_res.fact_revenue_pipeline_df):,} | "
        f"fact_renewal_radar={len(enrich_res.fact_renewal_radar_df):,} | "
        f"fact_churn_signals={len(enrich_res.fact_churn_signals_df):,}"
    )

    if not args.skip_mysql:
        print("\n=== 3. Loading MySQL Star Schema ===")
        load_res = run_load_mysql(
            ingest_result=ingest_res,
            enrich_result=enrich_res,
            init_schema=args.init_schema,
        )
        print(
            f"Run #{load_res.run_id} -> Accounts={load_res.accounts_scored:,}, "
            f"Quarantine={load_res.quarantine_rows_loaded:,}"
        )

    if not args.skip_report:
        print("\n=== 4. Generating Executive PDF Report ===")
        rep_res = run_report(
            ingest_result=ingest_res,
            enrich_result=enrich_res,
            prefer_mysql=not args.skip_mysql,
        )
        print(f"PDF written to: {rep_res.pdf_path}")

    if not args.skip_pbip:
        print("\n=== 5. Scaffolding Power BI (.pbip) Project ===")
        pbip_res = run_scaffold_pbip()
        print(f"PBIP file: {pbip_res.pbip_file}")
        print(f"Pages:     {', '.join(pbip_res.pages_created)}")

    print("\nPipeline finished.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
