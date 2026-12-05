from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fpdf import FPDF
from fpdf.enums import XPos, YPos
import pandas as pd
from sqlalchemy import text

import config
from src.enrich_pipeline_churn import EnrichPipelineChurnResult, run_enrich_pipeline_churn
from src.ingest import IngestResult, run_ingest
from src.load_mysql import get_mysql_engine


@dataclass
class ReportResult:
    pdf_path: Path
    total_accounts: int
    total_pipeline_value: float
    total_weighted_pipeline: float
    early_warning_accounts: int
    quarantined_rows_count: int


def _safe_text(val: Any) -> str:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return ""
    text_val = str(val)
    replacements = {
        "\u2014": "-",
        "\u2013": "-",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u20ac": "EUR ",
        "\u00a3": "GBP ",
    }
    for src_ch, dst_ch in replacements.items():
        text_val = text_val.replace(src_ch, dst_ch)
    return text_val.encode("latin-1", errors="replace").decode("latin-1")


def _load_metrics_from_mysql() -> dict[str, Any] | None:
    try:
        engine = get_mysql_engine(create_db_if_missing=False)
        with engine.connect() as conn:
            pipe_df = pd.read_sql(
                text(
                    """
                    SELECT
                        pipeline_stage,
                        account_tier,
                        opportunity_count,
                        total_pipeline_value,
                        total_weighted_pipeline,
                        avg_win_prob_pct
                    FROM vw_pipeline_stage_summary
                    ORDER BY total_pipeline_value DESC
                    """
                ),
                conn,
            )

            warn_df = pd.read_sql(
                text(
                    """
                    SELECT
                        customer_id,
                        country,
                        account_tier,
                        days_since_last_order,
                        churn_risk_score,
                        churn_risk_tier,
                        expected_renewal_value
                    FROM vw_churn_early_warning
                    ORDER BY churn_risk_score DESC, expected_renewal_value DESC
                    """
                ),
                conn,
            )

            q_cnt = conn.execute(text("SELECT COUNT(*) FROM quarantine_rows")).scalar() or 0
            cust_cnt = conn.execute(text("SELECT COUNT(*) FROM dim_customer")).scalar() or 0
            warn_cnt = (
                conn.execute(text("SELECT COUNT(*) FROM fact_renewal_radar WHERE early_warning_flag = 1")).scalar()
                or 0
            )

        engine.dispose()
        return {
            "pipe_df": pipe_df,
            "warn_df": warn_df,
            "quarantined_rows_count": int(q_cnt),
            "total_accounts": int(cust_cnt),
            "early_warning_accounts": int(warn_cnt),
        }
    except Exception:
        return None


def _build_metrics_from_frames(
    ingest_result: IngestResult,
    enrich_result: EnrichPipelineChurnResult,
) -> dict[str, Any]:
    frp = enrich_result.fact_revenue_pipeline_df.copy()
    frr = enrich_result.fact_renewal_radar_df.copy()
    fcs = enrich_result.fact_churn_signals_df.copy()

    if not frp.empty:
        pipe_df = (
            frp.groupby(["pipeline_stage", "account_tier"], as_index=False)
            .agg(
                opportunity_count=("opportunity_id", "count"),
                total_pipeline_value=("estimated_deal_value", "sum"),
                total_weighted_pipeline=("weighted_pipeline_value", "sum"),
                avg_win_prob_pct=("win_probability", lambda s: round(float(s.mean()) * 100.0, 1)),
            )
            .sort_values("total_pipeline_value", ascending=False)
        )
        pipe_df["total_pipeline_value"] = pipe_df["total_pipeline_value"].round(2)
        pipe_df["total_weighted_pipeline"] = pipe_df["total_weighted_pipeline"].round(2)
    else:
        pipe_df = pd.DataFrame(
            columns=[
                "pipeline_stage",
                "account_tier",
                "opportunity_count",
                "total_pipeline_value",
                "total_weighted_pipeline",
                "avg_win_prob_pct",
            ]
        )

    if not fcs.empty:
        warn = fcs[fcs["churn_risk_tier"].isin(["HIGH", "CRITICAL"])].merge(
            frr[["customer_id", "expected_renewal_value"]] if not frr.empty else pd.DataFrame(columns=["customer_id", "expected_renewal_value"]),
            on="customer_id",
            how="left",
        )
        warn_df = warn.sort_values(
            ["churn_risk_score", "expected_renewal_value"], ascending=[False, False]
        )[
            [
                "customer_id",
                "country",
                "account_tier",
                "days_since_last_order",
                "churn_risk_score",
                "churn_risk_tier",
                "expected_renewal_value",
            ]
        ]
    else:
        warn_df = pd.DataFrame(
            columns=[
                "customer_id",
                "country",
                "account_tier",
                "days_since_last_order",
                "churn_risk_score",
                "churn_risk_tier",
                "expected_renewal_value",
            ]
        )

    warn_cnt = int(frr["early_warning_flag"].sum()) if not frr.empty and "early_warning_flag" in frr.columns else 0

    return {
        "pipe_df": pipe_df,
        "warn_df": warn_df,
        "quarantined_rows_count": int(len(ingest_result.quarantine_df)),
        "total_accounts": int(len(enrich_result.dim_customer_df)),
        "early_warning_accounts": warn_cnt,
    }


class RadarPDF(FPDF):
    def header(self) -> None:
        self.set_font("Helvetica", "B", 13)
        self.cell(
            0,
            8,
            _safe_text("Revenue Pipeline, Churn & Renewal Early-Warning Radar"),
            new_x=XPos.LMARGIN,
            new_y=YPos.NEXT,
        )
        self.set_font("Helvetica", "", 9)
        self.set_text_color(90, 90, 90)
        self.cell(
            0,
            5,
            _safe_text(
                f"Snapshot: {config.SNAPSHOT_DATE} | Renewal Window: {config.RENEWAL_HORIZON_DAYS}d | "
                f"Churn Threshold: {config.CHURN_INACTIVE_DAYS}d | DB: {config.MYSQL_DATABASE}"
            ),
            new_x=XPos.LMARGIN,
            new_y=YPos.NEXT,
        )
        self.set_text_color(0, 0, 0)
        self.ln(2)

    def footer(self) -> None:
        self.set_y(-12)
        self.set_font("Helvetica", "I", 8)
        self.set_text_color(110, 110, 110)
        self.cell(0, 6, _safe_text(f"Page {self.page_no()}"), align="C")
        self.set_text_color(0, 0, 0)

    def section_title(self, title: str) -> None:
        self.set_font("Helvetica", "B", 11)
        self.set_fill_color(235, 240, 248)
        self.cell(
            0,
            7,
            _safe_text(f"  {title}"),
            fill=True,
            new_x=XPos.LMARGIN,
            new_y=YPos.NEXT,
        )
        self.ln(2)


def run_report(
    ingest_result: IngestResult | None = None,
    enrich_result: EnrichPipelineChurnResult | None = None,
    prefer_mysql: bool = True,
) -> ReportResult:
    config.ensure_directories()

    metrics = _load_metrics_from_mysql() if prefer_mysql else None
    if metrics is None:
        if ingest_result is None or enrich_result is None:
            ingest_result = run_ingest()
            enrich_result = run_enrich_pipeline_churn(ingest_result)
        metrics = _build_metrics_from_frames(ingest_result, enrich_result)

    pipe_df: pd.DataFrame = metrics["pipe_df"]
    warn_df: pd.DataFrame = metrics["warn_df"]
    total_accounts = int(metrics["total_accounts"])
    early_warn_cnt = int(metrics["early_warning_accounts"])
    q_count = int(metrics["quarantined_rows_count"])

    total_pipe = float(pipe_df["total_pipeline_value"].sum()) if not pipe_df.empty else 0.0
    total_weighted = float(pipe_df["total_weighted_pipeline"].sum()) if not pipe_df.empty else 0.0

    pdf = RadarPDF(orientation="P", unit="mm", format="A4")
    pdf.set_auto_page_break(auto=True, margin=14)
    pdf.add_page()

    # 1. Executive KPIs
    pdf.section_title("1. Executive Pipeline & Early-Warning Summary")
    pdf.set_font("Helvetica", "", 10)
    kpi_lines = [
        f"Active Accounts: {total_accounts:,}   |   Pipeline Value: {total_pipe:,.2f}   |   Weighted Pipeline: {total_weighted:,.2f}",
        f"Early-Warning Accounts: {early_warn_cnt:,}   |   High/Critical Watchlist: {len(warn_df):,}   |   Quarantined Rows: {q_count:,}",
    ]
    for line in kpi_lines:
        pdf.cell(0, 6, _safe_text(line), new_x=XPos.LMARGIN, new_y=YPos.NEXT)
    pdf.ln(3)

    # 2. Pipeline Stage Breakdown
    pdf.section_title("2. Revenue Pipeline by Stage & Account Tier")
    pdf.set_font("Helvetica", "B", 8.5)
    col_w_p = [46, 28, 22, 34, 34, 26]
    headers_p = ["Stage", "Tier", "Opps", "Pipeline Val", "Weighted Val", "Win %"]
    for w, h in zip(col_w_p, headers_p):
        pdf.cell(w, 6, _safe_text(h), border=1)
    pdf.ln()

    pdf.set_font("Helvetica", "", 8.5)
    if pipe_df.empty:
        pdf.cell(sum(col_w_p), 6, _safe_text("No pipeline rows available."), border=1, new_x=XPos.LMARGIN, new_y=YPos.NEXT)
    else:
        for _, r in pipe_df.iterrows():
            vals = [
                str(r["pipeline_stage"]),
                str(r["account_tier"]),
                f"{int(r['opportunity_count']):,}",
                f"{float(r['total_pipeline_value']):,.2f}",
                f"{float(r['total_weighted_pipeline']):,.2f}",
                f"{float(r['avg_win_prob_pct']):.1f}%",
            ]
            for w, v in zip(col_w_p, vals):
                pdf.cell(w, 6, _safe_text(v), border=1)
            pdf.ln()
    pdf.ln(3)

    # 3. Top Churn & Renewal Early-Warning Accounts
    pdf.section_title("3. Top High / Critical Churn Early-Warning Accounts")
    pdf.set_font("Helvetica", "B", 8.5)
    col_w_w = [26, 40, 24, 24, 22, 26, 30]
    headers_w = ["Customer", "Country", "Tier", "Idle Days", "Score", "Risk Tier", "Renewal Val"]
    for w, h in zip(col_w_w, headers_w):
        pdf.cell(w, 6, _safe_text(h), border=1)
    pdf.ln()

    pdf.set_font("Helvetica", "", 8.5)
    if warn_df.empty:
        pdf.cell(sum(col_w_w), 6, _safe_text("No high/critical churn accounts."), border=1, new_x=XPos.LMARGIN, new_y=YPos.NEXT)
    else:
        for _, r in warn_df.head(25).iterrows():
            ren_v = 0.0 if pd.isna(r["expected_renewal_value"]) else float(r["expected_renewal_value"])
            vals = [
                str(r["customer_id"]),
                str(r["country"])[:22],
                str(r["account_tier"]),
                f"{int(r['days_since_last_order'])}d",
                f"{int(r['churn_risk_score'])}",
                str(r["churn_risk_tier"]),
                f"{ren_v:,.2f}",
            ]
            for w, v in zip(col_w_w, vals):
                pdf.cell(w, 6, _safe_text(v), border=1)
            pdf.ln()

    out_path = config.PDF_REPORT_PATH
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pdf.output(str(out_path))

    return ReportResult(
        pdf_path=out_path,
        total_accounts=total_accounts,
        total_pipeline_value=round(total_pipe, 2),
        total_weighted_pipeline=round(total_weighted, 2),
        early_warning_accounts=early_warn_cnt,
        quarantined_rows_count=q_count,
    )


if __name__ == "__main__":
    res = run_report()
    print(f"PDF generated: {res.pdf_path}")
    print(
        f"Accounts={res.total_accounts:,} | Pipeline={res.total_pipeline_value:,.2f} | "
        f"Weighted={res.total_weighted_pipeline:,.2f} | Early Warnings={res.early_warning_accounts:,} | "
        f"Quarantined={res.quarantined_rows_count:,}"
    )