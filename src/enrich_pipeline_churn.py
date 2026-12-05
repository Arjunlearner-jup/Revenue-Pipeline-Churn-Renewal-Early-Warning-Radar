from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

import numpy as np
import pandas as pd

import config
from src.ingest import IngestResult, run_ingest


@dataclass
class EnrichPipelineChurnResult:
    dim_date_df: pd.DataFrame
    dim_account_tier_df: pd.DataFrame
    dim_customer_df: pd.DataFrame
    fact_revenue_pipeline_df: pd.DataFrame
    fact_renewal_radar_df: pd.DataFrame
    fact_churn_signals_df: pd.DataFrame


def _build_dim_date(min_dt: date, max_dt: date) -> pd.DataFrame:
    start_d = min(min_dt, config.SNAPSHOT_DATE) - timedelta(days=7)
    end_d = max(max_dt, config.SNAPSHOT_DATE) + timedelta(days=30)
    dates = pd.date_range(start=start_d, end=end_d, freq="D")

    df = pd.DataFrame({"full_ts": dates})
    df["full_date"] = df["full_ts"].dt.date
    df["date_key"] = df["full_ts"].dt.strftime("%Y%m%d").astype(int)
    df["year_num"] = df["full_ts"].dt.year.astype(int)
    df["quarter_num"] = df["full_ts"].dt.quarter.astype(int)
    df["month_num"] = df["full_ts"].dt.month.astype(int)
    df["month_name"] = df["full_ts"].dt.strftime("%B")
    df["year_month"] = df["full_ts"].dt.strftime("%Y-%m")
    df["week_of_year"] = df["full_ts"].dt.isocalendar().week.astype(int)
    df["day_of_week"] = (df["full_ts"].dt.dayofweek + 1).astype(int)
    df["day_name"] = df["full_ts"].dt.strftime("%A")
    df["is_weekend"] = df["full_ts"].dt.dayofweek.isin([5, 6]).astype(int)

    return df[
        [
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
    ].reset_index(drop=True)


def _build_dim_account_tier() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "tier_name": tier,
                "min_revenue": round(min_rev, 2),
                "base_conversion_prob": round(prob, 4),
            }
            for tier, min_rev, prob in config.ACCOUNT_TIER_RULES
        ]
    )


def _assign_tier(total_rev: float) -> tuple[str, float]:
    sorted_rules = sorted(config.ACCOUNT_TIER_RULES, key=lambda x: x[1], reverse=True)
    for tier, min_rev, prob in sorted_rules:
        if total_rev >= min_rev:
            return tier, prob
    return "Standard", 0.40


def run_enrich_pipeline_churn(ingest_result: IngestResult) -> EnrichPipelineChurnResult:
    lines = ingest_result.clean_lines_df.copy()
    dim_tier_df = _build_dim_account_tier()

    if lines.empty:
        empty_date = _build_dim_date(config.SNAPSHOT_DATE, config.SNAPSHOT_DATE)
        return EnrichPipelineChurnResult(
            dim_date_df=empty_date,
            dim_account_tier_df=dim_tier_df,
            dim_customer_df=pd.DataFrame(),
            fact_revenue_pipeline_df=pd.DataFrame(),
            fact_renewal_radar_df=pd.DataFrame(),
            fact_churn_signals_df=pd.DataFrame(),
        )

    # Order-level table per customer
    orders = (
        lines.groupby(["customer_id", "invoice_id"], as_index=False)
        .agg(
            country=("country", "first"),
            order_date=("invoice_date", "min"),
            order_units=("quantity", "sum"),
            order_revenue=("line_amount", "sum"),
        )
        .sort_values(["customer_id", "order_date", "invoice_id"])
        .reset_index(drop=True)
    )

    # Median inter-order gap per customer when >= 2 distinct order dates exist
    order_dates_by_cust = orders.groupby("customer_id")["order_date"].unique()
    cadence_map: dict[str, int] = {}
    for cust_id, d_arr in order_dates_by_cust.items():
        d_sorted = sorted(d_arr)
        if len(d_sorted) >= 2:
            gaps = [(d_sorted[i] - d_sorted[i - 1]).days for i in range(1, len(d_sorted))]
            pos_gaps = [g for g in gaps if g > 0]
            if pos_gaps:
                cadence_map[cust_id] = int(np.clip(round(float(np.median(pos_gaps))), 15, 240))
                continue
        cadence_map[cust_id] = config.DEFAULT_RENEWAL_CYCLE_DAYS

    # Recent vs prior order spend delta per customer
    spend_delta_map: dict[str, float] = {}
    for cust_id, grp in orders.groupby("customer_id"):
        vals = grp.sort_values(["order_date", "invoice_id"])["order_revenue"].to_numpy(dtype=float)
        if len(vals) >= 2:
            mid = len(vals) // 2
            prior_avg = float(np.mean(vals[:mid]))
            recent_avg = float(np.mean(vals[mid:]))
            spend_delta_map[cust_id] = round(recent_avg - prior_avg, 2)
        else:
            spend_delta_map[cust_id] = 0.0

    cust_summary = (
        orders.groupby("customer_id", as_index=False)
        .agg(
            country=("country", "first"),
            first_order_date=("order_date", "min"),
            last_order_date=("order_date", "max"),
            total_orders=("invoice_id", "nunique"),
            total_units=("order_units", "sum"),
            total_revenue=("order_revenue", "sum"),
        )
        .sort_values("customer_id")
        .reset_index(drop=True)
    )

    cust_summary["total_revenue"] = cust_summary["total_revenue"].round(2)
    cust_summary["avg_order_value"] = (
        cust_summary["total_revenue"] / cust_summary["total_orders"].replace(0, np.nan)
    ).fillna(0.0).round(2)
    cust_summary["first_order_date_key"] = (
        pd.to_datetime(cust_summary["first_order_date"]).dt.strftime("%Y%m%d").astype(int)
    )
    cust_summary["last_order_date_key"] = (
        pd.to_datetime(cust_summary["last_order_date"]).dt.strftime("%Y%m%d").astype(int)
    )
    cust_summary["expected_cadence_days"] = (
        cust_summary["customer_id"].map(cadence_map).fillna(config.DEFAULT_RENEWAL_CYCLE_DAYS).astype(int)
    )

    tiers_and_probs = cust_summary["total_revenue"].apply(_assign_tier)
    cust_summary["account_tier"] = [t[0] for t in tiers_and_probs]
    cust_summary["_base_prob"] = [t[1] for t in tiers_and_probs]

    dim_customer_df = cust_summary[
        [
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
    ].copy()

    pipeline_rows: list[dict] = []
    renewal_rows: list[dict] = []
    churn_rows: list[dict] = []

    for _, r in cust_summary.iterrows():
        cust_id = str(r["customer_id"])
        country = str(r["country"])
        tier = str(r["account_tier"])
        base_prob = float(r["_base_prob"])
        last_ord: date = r["last_order_date"]
        cadence_days = int(r["expected_cadence_days"])
        aov = float(r["avg_order_value"])
        total_rev = float(r["total_revenue"])
        total_orders = int(r["total_orders"])

        days_since = max(0, (config.SNAPSHOT_DATE - last_ord).days)
        cadence_ratio = round(days_since / max(1, cadence_days), 2)
        spend_delta = spend_delta_map.get(cust_id, 0.0)

        # Risk score (0-100) based on recency vs cadence, inactivity threshold, spend contraction, and single-order risk
        score = 0
        if cadence_ratio >= 2.0:
            score += 45
        elif cadence_ratio >= 1.3:
            score += 25
        elif cadence_ratio >= 1.0:
            score += 12

        if days_since >= config.CHURN_INACTIVE_DAYS:
            score += 30
        elif days_since >= int(config.CHURN_INACTIVE_DAYS * 0.65):
            score += 15

        if spend_delta < 0 and total_rev > 0:
            drop_pct = min(1.0, abs(spend_delta) / max(1.0, aov))
            score += int(round(drop_pct * 20))

        if total_orders == 1:
            score += 10

        churn_score = int(np.clip(score, 0, 100))

        reasons: list[str] = []
        if cadence_ratio >= 1.3:
            reasons.append(f"Order gap {cadence_ratio:.2f}x expected cadence ({days_since}d vs {cadence_days}d)")
        if days_since >= config.CHURN_INACTIVE_DAYS:
            reasons.append(f"Inactive {days_since}d (>= {config.CHURN_INACTIVE_DAYS}d threshold)")
        if spend_delta < -50.0:
            reasons.append(f"Recent order value down {abs(spend_delta):,.2f}")
        if total_orders == 1:
            reasons.append("Single historical order (no repeat cycle yet)")
        if not reasons:
            reasons.append("Healthy ordering cadence and spend trend")

        if churn_score >= config.CRITICAL_RISK_SCORE_THRESHOLD:
            risk_tier = "CRITICAL"
        elif churn_score >= config.HIGH_RISK_SCORE_THRESHOLD:
            risk_tier = "HIGH"
        elif churn_score >= 35:
            risk_tier = "MEDIUM"
        else:
            risk_tier = "LOW"

        churn_rows.append(
            {
                "customer_id": cust_id,
                "country": country,
                "account_tier": tier,
                "days_since_last_order": days_since,
                "expected_cadence_days": cadence_days,
                "cadence_ratio": cadence_ratio,
                "recent_vs_prior_spend_delta": round(spend_delta, 2),
                "churn_risk_score": churn_score,
                "churn_risk_tier": risk_tier,
                "early_warning_reason": "; ".join(reasons)[:255],
            }
        )

        # Renewal radar record
        exp_renewal_date = last_ord + timedelta(days=cadence_days)
        days_to_renewal = (exp_renewal_date - config.SNAPSHOT_DATE).days
        exp_renewal_val = round(max(50.0, aov if aov > 0 else total_rev), 2)
        renewal_date_key = int(pd.Timestamp(exp_renewal_date).strftime("%Y%m%d"))

        if days_since >= config.CHURN_INACTIVE_DAYS * 1.5 and risk_tier in ("HIGH", "CRITICAL"):
            ren_status = "CHURN_THREAT"
        elif days_to_renewal < 0:
            ren_status = "OVERDUE_RENEWAL"
        elif days_to_renewal <= config.RENEWAL_HORIZON_DAYS:
            ren_status = "UPCOMING_WINDOW"
        else:
            ren_status = "ON_TRACK"

        early_warn = (
            1
            if (
                ren_status in ("OVERDUE_RENEWAL", "CHURN_THREAT")
                or risk_tier in ("HIGH", "CRITICAL")
                or (ren_status == "UPCOMING_WINDOW" and churn_score >= 45)
            )
            else 0
        )

        renewal_rows.append(
            {
                "renewal_id": f"REN-{cust_id}",
                "customer_id": cust_id,
                "country": country,
                "account_tier": tier,
                "last_order_date": last_ord,
                "expected_renewal_date": exp_renewal_date,
                "renewal_date_key": renewal_date_key,
                "days_to_renewal": int(days_to_renewal),
                "expected_renewal_value": exp_renewal_val,
                "renewal_health_status": ren_status,
                "early_warning_flag": early_warn,
            }
        )

        # Pipeline opportunity record
        if risk_tier in ("HIGH", "CRITICAL"):
            stage = "AT_RISK_RECOVERY"
            win_prob = round(max(0.10, base_prob * 0.45), 4)
            proj_close = config.SNAPSHOT_DATE + timedelta(days=21)
        elif days_to_renewal <= 30:
            stage = "COMMIT"
            win_prob = round(min(0.95, base_prob * 1.10), 4)
            proj_close = max(config.SNAPSHOT_DATE + timedelta(days=7), exp_renewal_date)
        elif days_to_renewal <= config.RENEWAL_HORIZON_DAYS:
            stage = "BEST_CASE"
            win_prob = round(base_prob, 4)
            proj_close = max(config.SNAPSHOT_DATE + timedelta(days=14), exp_renewal_date)
        else:
            stage = "EARLY_PIPELINE"
            win_prob = round(max(0.15, base_prob * 0.75), 4)
            proj_close = max(config.SNAPSHOT_DATE + timedelta(days=30), exp_renewal_date)

        deal_val = round(exp_renewal_val * (1.15 if tier == "Strategic" else 1.0), 2)
        weighted_val = round(deal_val * win_prob, 2)
        close_key = int(pd.Timestamp(proj_close).strftime("%Y%m%d"))

        pipeline_rows.append(
            {
                "opportunity_id": f"OPP-{cust_id}",
                "customer_id": cust_id,
                "country": country,
                "account_tier": tier,
                "pipeline_stage": stage,
                "projected_close_date": proj_close,
                "projected_close_date_key": close_key,
                "estimated_deal_value": deal_val,
                "win_probability": win_prob,
                "weighted_pipeline_value": weighted_val,
                "days_since_last_order": days_since,
            }
        )

    fact_revenue_pipeline_df = pd.DataFrame(pipeline_rows)
    fact_renewal_radar_df = pd.DataFrame(renewal_rows)
    fact_churn_signals_df = pd.DataFrame(churn_rows)

    max_proj_close = (
        max(fact_revenue_pipeline_df["projected_close_date"])
        if not fact_revenue_pipeline_df.empty
        else config.SNAPSHOT_DATE
    )
    max_exp_renewal = (
        max(fact_renewal_radar_df["expected_renewal_date"])
        if not fact_renewal_radar_df.empty
        else config.SNAPSHOT_DATE
    )
    min_d = lines["invoice_date"].min()
    max_d = max(lines["invoice_date"].max(), max_proj_close, max_exp_renewal)
    dim_date_df = _build_dim_date(min_d, max_d)

    return EnrichPipelineChurnResult(
        dim_date_df=dim_date_df,
        dim_account_tier_df=dim_tier_df,
        dim_customer_df=dim_customer_df,
        fact_revenue_pipeline_df=fact_revenue_pipeline_df,
        fact_renewal_radar_df=fact_renewal_radar_df,
        fact_churn_signals_df=fact_churn_signals_df,
    )


if __name__ == "__main__":
    ing = run_ingest()
    enr = run_enrich_pipeline_churn(ing)
    print(f"dim_customer: {len(enr.dim_customer_df):,} rows")
    print(f"fact_revenue_pipeline: {len(enr.fact_revenue_pipeline_df):,} rows")
    print(f"fact_renewal_radar: {len(enr.fact_renewal_radar_df):,} rows")
    print(f"fact_churn_signals: {len(enr.fact_churn_signals_df):,} rows")