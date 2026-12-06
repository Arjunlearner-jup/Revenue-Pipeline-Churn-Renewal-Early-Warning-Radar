from __future__ import annotations

"""Generate the Revenue Pipeline, Churn & Renewal Early-Warning Radar Power BI
project from the revenue_radar_engine MySQL schema.

Run from the project root with its configured Python environment:
    python src/scaffold_pbip.py

This generator writes under config.PBIP_DIR. It does not connect to MySQL.
"""

import json
import shutil
import sys
import uuid
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import config  # noqa: E402

PAGE_WIDTH = 1280
PAGE_HEIGHT = 720
REPORT_VERSION = "5.55"
THEME_NAME = "CY24SU06"
PAGES = [
    "Revenue Pipeline Radar",
    "Renewal Risk Radar",
    "Churn Early-Warning Radar",
]

# Primary key / lookup columns per dimension table (marked with isKey in TMDL)
DIM_KEYS: dict[str, str] = {
    "dim_account_tier": "tier_name",
    "dim_customer": "customer_id",
    "dim_date": "date_key",
}

# Column names and data types matched to revenue_radar_engine in MySQL
TABLE_SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "dim_account_tier": [
        ("tier_id", "int64"),
        ("tier_name", "string"),
        ("min_revenue", "double"),
        ("base_conversion_prob", "double"),
    ],
    "dim_customer": [
        ("customer_id", "string"),
        ("country", "string"),
        ("account_tier", "string"),
        ("first_order_date", "dateTime"),
        ("first_order_date_key", "int64"),
        ("last_order_date", "dateTime"),
        ("last_order_date_key", "int64"),
        ("total_orders", "int64"),
        ("total_units", "int64"),
        ("total_revenue", "double"),
        ("avg_order_value", "double"),
        ("expected_cadence_days", "int64"),
    ],
    "dim_date": [
        ("date_key", "int64"),
        ("full_date", "dateTime"),
        ("year_num", "int64"),
        ("quarter_num", "int64"),
        ("month_num", "int64"),
        ("month_name", "string"),
        ("year_month", "string"),
        ("week_of_year", "int64"),
        ("day_of_week", "int64"),
        ("day_name", "string"),
        ("is_weekend", "int64"),
    ],
    "fact_revenue_pipeline": [
        ("opportunity_id", "string"),
        ("customer_id", "string"),
        ("country", "string"),
        ("account_tier", "string"),
        ("pipeline_stage", "string"),
        ("projected_close_date", "dateTime"),
        ("projected_close_date_key", "int64"),
        ("estimated_deal_value", "double"),
        ("win_probability", "double"),
        ("weighted_pipeline_value", "double"),
        ("days_since_last_order", "int64"),
    ],
    "fact_renewal_radar": [
        ("renewal_id", "string"),
        ("customer_id", "string"),
        ("country", "string"),
        ("account_tier", "string"),
        ("last_order_date", "dateTime"),
        ("expected_renewal_date", "dateTime"),
        ("renewal_date_key", "int64"),
        ("days_to_renewal", "int64"),
        ("expected_renewal_value", "double"),
        ("renewal_health_status", "string"),
        ("early_warning_flag", "int64"),
    ],
    "fact_churn_signals": [
        ("customer_id", "string"),
        ("country", "string"),
        ("account_tier", "string"),
        ("days_since_last_order", "int64"),
        ("expected_cadence_days", "int64"),
        ("cadence_ratio", "double"),
        ("recent_vs_prior_spend_delta", "double"),
        ("churn_risk_score", "int64"),
        ("churn_risk_tier", "string"),
        ("early_warning_reason", "string"),
    ],
    "vw_pipeline_stage_summary": [
        ("pipeline_stage", "string"),
        ("account_tier", "string"),
        ("opportunity_count", "int64"),
        ("total_pipeline_value", "double"),
        ("total_weighted_pipeline", "double"),
        ("avg_win_prob_pct", "double"),
    ],
    "vw_renewal_risk_radar": [
        ("renewal_health_status", "string"),
        ("account_tier", "string"),
        ("renewal_count", "int64"),
        ("early_warning_accounts", "int64"),
        ("total_renewal_value", "double"),
        ("at_risk_renewal_value", "double"),
    ],
    "vw_churn_early_warning": [
        ("customer_id", "string"),
        ("country", "string"),
        ("account_tier", "string"),
        ("days_since_last_order", "int64"),
        ("expected_cadence_days", "int64"),
        ("cadence_ratio", "double"),
        ("recent_vs_prior_spend_delta", "double"),
        ("churn_risk_score", "int64"),
        ("churn_risk_tier", "string"),
        ("early_warning_reason", "string"),
        ("expected_renewal_date", "dateTime"),
        ("expected_renewal_value", "double"),
    ],
}


def write_utf8(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text.lstrip("\ufeff"), encoding="utf-8", newline="\n")


def write_json(path: Path, payload: Any) -> None:
    write_utf8(path, json.dumps(payload, indent=2, ensure_ascii=False))


def lineage() -> str:
    return str(uuid.uuid4())


def build_table_tmdl(
    name: str,
    columns: list[tuple[str, str]],
    mysql_server: str,
    mysql_database: str,
) -> str:
    key_col = DIM_KEYS.get(name)
    blocks = []
    for col, dtype in columns:
        key_line = "\n\t\tisKey" if col == key_col else ""
        blocks.append(
            f"\tcolumn {col}\n"
            f"\t\tdataType: {dtype}{key_line}\n"
            f"\t\tlineageTag: {lineage()}\n"
            f"\t\tsummarizeBy: none\n"
            f"\t\tsourceColumn: {col}"
        )
    column_text = "\n\n".join(blocks)
    return (
        f"table {name}\n"
        f"\tlineageTag: {lineage()}\n\n"
        f"{column_text}\n\n"
        f"\tpartition {name} = m\n"
        f"\t\tmode: import\n"
        f"\t\tsource =\n"
        f"\t\t\tlet\n"
        f'\t\t\t    Source = MySQL.Database("{mysql_server}", "{mysql_database}"),\n'
        f'\t\t\t    dbo_{name} = Source{{[Schema="{mysql_database}",Item="{name}"]}}[Data]\n'
        f"\t\t\tin\n"
        f"\t\t\t    dbo_{name}\n"
    )


def tmdl_model() -> str:
    refs = "\n".join(f"ref table {name}" for name in [*TABLE_SCHEMAS, "_Measures"])
    return (
        "model Model\n"
        "\tculture: en-US\n"
        "\tdefaultPowerBIDataSourceVersion: powerBI_V3\n"
        "\tsourceQueryCulture: en-US\n"
        "\tdataAccessOptions\n"
        "\t\tlegacyRedirects\n"
        "\t\treturnErrorValuesAsNull\n\n"
        f"{refs}\n"
    )


def tmdl_measures() -> str:
    measures = [
        ("Estimated Pipeline Value", "SUM(fact_revenue_pipeline[estimated_deal_value])", "#,##0.00"),
        ("Weighted Pipeline Value", "SUM(fact_revenue_pipeline[weighted_pipeline_value])", "#,##0.00"),
        ("Open Opportunities", "COUNTROWS(fact_revenue_pipeline)", "#,##0"),
        ("Expected Renewal Value", "SUM(fact_renewal_radar[expected_renewal_value])", "#,##0.00"),
        ("Early Warning Renewals","COUNTROWS(FILTER(fact_renewal_radar, fact_renewal_radar[early_warning_flag] = TRUE()))","#,##0",),
        ("Tracked Accounts", "COUNTROWS(fact_churn_signals)", "#,##0"),
        ("Avg Churn Risk Score", "AVERAGE(fact_churn_signals[churn_risk_score])", "0.0"),
        ("Spend Delta vs Prior", "SUM(fact_churn_signals[recent_vs_prior_spend_delta])", "+#,##0.00;-#,##0.00;0.00"),
    ]
    parts = [
        f"\tmeasure '{name}' = {expr}\n\t\tformatString: {fmt}\n\t\tlineageTag: {lineage()}"
        for name, expr, fmt in measures
    ]
    return (
        f"table _Measures\n"
        f"\tlineageTag: {lineage()}\n\n"
        + "\n\n".join(parts)
        + f"\n\n\tcolumn HiddenCol\n"
        f"\t\tdataType: int64\n"
        f"\t\tisHidden\n"
        f"\t\tlineageTag: {lineage()}\n"
        f"\t\tsummarizeBy: none\n"
        f"\t\tsourceColumn: [Value]\n\n"
        f"\tpartition _Measures = calculated\n"
        f"\t\tmode: import\n"
        f"\t\tsource = {{0}}\n"
    )


def tmdl_relationships() -> str:
    rels = [
        ("fact_revenue_pipeline.customer_id", "dim_customer.customer_id", True),
        ("fact_renewal_radar.customer_id", "dim_customer.customer_id", True),
        ("fact_churn_signals.customer_id", "dim_customer.customer_id", True),
        ("fact_revenue_pipeline.account_tier", "dim_account_tier.tier_name", True),
        ("fact_renewal_radar.account_tier", "dim_account_tier.tier_name", True),
        ("fact_churn_signals.account_tier", "dim_account_tier.tier_name", True),
        ("fact_revenue_pipeline.projected_close_date_key", "dim_date.date_key", True),
        ("fact_renewal_radar.renewal_date_key", "dim_date.date_key", False),
    ]
    blocks = []
    for a, b, active in rels:
        inactive_line = "\n\tisActive: false" if not active else ""
        blocks.append(f"relationship {lineage()}\n\tfromColumn: {a}\n\ttoColumn: {b}{inactive_line}")
    return "\n\n".join(blocks) + "\n"


def col_select(alias: str, table: str, col: str) -> dict[str, Any]:
    return {"Column": {"Expression": {"SourceRef": {"Source": alias}}, "Property": col}, "Name": f"{table}.{col}"}


def measure_select(name: str) -> dict[str, Any]:
    return {"Measure": {"Expression": {"SourceRef": {"Source": "m"}}, "Property": name}, "Name": f"_Measures.{name}"}


def visual(
    vid: str, kind: str, x: int, y: int, w: int, h: int, order: int,
    projections: dict[str, Any], selects: list[dict[str, Any]],
    tables: list[tuple[str, str]],
    objects: dict[str, Any] | None = None,
    order_by: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    query: dict[str, Any] = {
        "Version": 2,
        "From": [{"Name": a, "Entity": t, "Type": 0} for a, t in tables],
        "Select": selects,
    }
    if order_by:
        query["OrderBy"] = order_by
    single_visual: dict[str, Any] = {
        "visualType": kind,
        "projections": projections,
        "prototypeQuery": query,
        "drillFilterOtherVisuals": True,
    }
    if objects:
        single_visual["objects"] = objects
    cfg = {
        "name": vid,
        "layouts": [{"id": 0, "position": {"x": x, "y": y, "z": order * 1000, "width": w, "height": h, "tabOrder": order}}],
        "singleVisual": single_visual,
    }
    return {
        "x": x, "y": y, "z": order * 1000, "width": w, "height": h, "tabOrder": order,
        "config": json.dumps(cfg, separators=(",", ":")), "filters": "[]",
    }


def header(title: str, subtitle: str) -> dict[str, Any]:
    cfg = {
        "name": "vis_page_header",
        "layouts": [{"id": 0, "position": {"x": 20, "y": 12, "z": 1000, "width": 1240, "height": 48, "tabOrder": 1}}],
        "singleVisual": {
            "visualType": "textbox",
            "drillFilterOtherVisuals": True,
            "objects": {
                "general": [{
                    "properties": {
                        "paragraphs": [
                            {"textRuns": [{"value": title, "textStyle": {"fontWeight": "bold", "fontSize": "20pt", "color": "#1B365D"}}]},
                            {"textRuns": [{"value": subtitle, "textStyle": {"fontSize": "9pt", "color": "#666666"}}]},
                        ]
                    }
                }]
            },
        },
    }
    return {
        "x": 20, "y": 12, "z": 1000, "width": 1240, "height": 48, "tabOrder": 1,
        "config": json.dumps(cfg, separators=(",", ":")), "filters": "[]",
    }


def slicer(table: str, col: str, vid: str, x: int, order: int) -> dict[str, Any]:
    q = f"{table}.{col}"
    return visual(
        vid, "slicer", x, 65, 300, 65, order,
        {"Values": [{"queryRef": q, "active": True}]},
        [col_select("s", table, col)],
        [("s", table)],
        objects={"data": [{"properties": {"mode": {"expr": {"Literal": {"Value": "'Dropdown'"}}}}}]},
    )


def card(name: str, vid: str, x: int, order: int) -> dict[str, Any]:
    return visual(
        vid, "card", x, 145, 290, 95, order,
        {"Values": [{"queryRef": f"_Measures.{name}", "active": True}]},
        [measure_select(name)],
        [("m", "_Measures")],
    )


def chart(vid: str, kind: str, table: str, category: str, measure: str, x: int, y: int, w: int, h: int, order: int) -> dict[str, Any]:
    return visual(
        vid, kind, x, y, w, h, order,
        {"Category": [{"queryRef": f"{table}.{category}", "active": True}], "Y": [{"queryRef": f"_Measures.{measure}"}]},
        [col_select("c", table, category), measure_select(measure)],
        [("c", table), ("m", "_Measures")],
        order_by=[{"Direction": 2, "Expression": {"Measure": {"Expression": {"SourceRef": {"Source": "m"}}, "Property": measure}}}],
    )


def table_visual(vid: str, x: int, y: int, w: int, h: int, order: int, columns: list[tuple[str, str]]) -> dict[str, Any]:
    aliases: dict[str, str] = {}
    sources: list[tuple[str, str]] = []
    selects = []
    refs = []
    for tab, col in columns:
        alias = aliases.get(tab)
        if alias is None:
            alias = f"t{len(aliases) + 1}"
            aliases[tab] = alias
            sources.append((alias, tab))
        selects.append(col_select(alias, tab, col))
        refs.append({"queryRef": f"{tab}.{col}"})
    return visual(vid, "tableEx", x, y, w, h, order, {"Values": refs}, selects, sources)


def page_one() -> list[dict[str, Any]]:
    v = [
        header(PAGES[0], "Estimated and weighted pipeline value, open opportunities, and stage mix."),
        slicer("dim_account_tier", "tier_name", "slicer_tier_p1", 20, 2),
        slicer("dim_customer", "country", "slicer_country_p1", 340, 3),
    ]
    v += [
        card(n, f"card_{i}_p1", x, i)
        for n, x, i in [
            ("Estimated Pipeline Value", 20, 4),
            ("Weighted Pipeline Value", 425, 5),
            ("Open Opportunities", 830, 6),
        ]
    ]
    v += [
        chart("chart_pipeline_by_tier", "clusteredBarChart", "dim_account_tier", "tier_name", "Weighted Pipeline Value", 20, 255, 600, 235, 7),
        chart("chart_pipeline_by_country", "donutChart", "dim_customer", "country", "Estimated Pipeline Value", 640, 255, 620, 235, 8),
        table_visual(
            "table_pipeline_stage_summary", 20, 505, 1240, 190, 9,
            [("vw_pipeline_stage_summary", c) for c in ["pipeline_stage", "account_tier", "opportunity_count", "total_pipeline_value", "total_weighted_pipeline", "avg_win_prob_pct"]],
        ),
    ]
    return v


def page_two() -> list[dict[str, Any]]:
    v = [
        header(PAGES[1], "Upcoming renewal value, early-warning accounts, and health status breakdown."),
        slicer("dim_account_tier", "tier_name", "slicer_tier_p2", 20, 2),
        slicer("fact_renewal_radar", "renewal_health_status", "slicer_health_p2", 340, 3),
    ]
    v += [
        card(n, f"card_{i}_p2", x, i)
        for n, x, i in [
            ("Expected Renewal Value", 20, 4),
            ("Early Warning Renewals", 425, 5),
            ("Tracked Accounts", 830, 6),
        ]
    ]
    v += [
        chart("chart_renewal_by_tier", "clusteredBarChart", "dim_account_tier", "tier_name", "Expected Renewal Value", 20, 255, 600, 235, 7),
        chart("chart_renewal_by_health", "donutChart", "fact_renewal_radar", "renewal_health_status", "Expected Renewal Value", 640, 255, 620, 235, 8),
        table_visual(
            "table_renewal_risk_radar", 20, 505, 1240, 190, 9,
            [("vw_renewal_risk_radar", c) for c in ["renewal_health_status", "account_tier", "renewal_count", "early_warning_accounts", "total_renewal_value", "at_risk_renewal_value"]],
        ),
    ]
    return v


def page_three() -> list[dict[str, Any]]:
    v = [
        header(PAGES[2], "Customer cadence slippage, spend deltas, and churn early-warning signals."),
        slicer("dim_account_tier", "tier_name", "slicer_tier_p3", 20, 2),
        slicer("fact_churn_signals", "churn_risk_tier", "slicer_risk_p3", 340, 3),
    ]
    v += [
        card(n, f"card_{i}_p3", x, i)
        for n, x, i in [
            ("Avg Churn Risk Score", 20, 4),
            ("Spend Delta vs Prior", 425, 5),
            ("Tracked Accounts", 830, 6),
        ]
    ]
    v += [
        chart("chart_churn_by_tier", "clusteredBarChart", "dim_account_tier", "tier_name", "Avg Churn Risk Score", 20, 255, 600, 235, 7),
        chart("chart_churn_by_risk", "donutChart", "fact_churn_signals", "churn_risk_tier", "Tracked Accounts", 640, 255, 620, 235, 8),
        table_visual(
            "table_churn_early_warning", 20, 505, 1240, 190, 9,
            [("vw_churn_early_warning", c) for c in ["customer_id", "country", "account_tier", "days_since_last_order", "expected_cadence_days", "cadence_ratio", "churn_risk_score", "churn_risk_tier", "early_warning_reason"]],
        ),
    ]
    return v


def section(i: int, name: str, visuals: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "id": i, "name": f"ReportSection{i + 1}", "displayName": name, "filters": "[]", "ordinal": i,
        "visualContainers": visuals, "config": "{}", "displayOption": 1, "width": PAGE_WIDTH, "height": PAGE_HEIGHT,
    }


def run_scaffold_pbip() -> dict[str, Any]:
    if hasattr(config, "ensure_directories"):
        config.ensure_directories()
    elif hasattr(config, "create_project_directories"):
        config.create_project_directories()

    base_dir = Path(getattr(config, "BASE_DIR", PROJECT_ROOT))
    root = Path(getattr(config, "PBIP_DIR", base_dir / "pbip"))
    name = getattr(config, "PBIP_PROJECT_NAME", "revenue_radar_engine")
    db_host = getattr(config, "MYSQL_HOST", getattr(config, "DB_HOST", "localhost"))
    db_port = int(getattr(config, "MYSQL_PORT", getattr(config, "DB_PORT", 3306)))
    db_name = getattr(config, "MYSQL_DATABASE", getattr(config, "DB_NAME", "revenue_radar_engine"))

    model_dir = root / f"{name}.SemanticModel"
    report_dir = root / f"{name}.Report"
    definition = model_dir / "definition"
    # Replace only the generator-owned model and report directories.
    for target in (model_dir, report_dir):
        if target.exists():
            shutil.rmtree(target)
    root.mkdir(parents=True, exist_ok=True)

    mysql_server = f"{db_host}:{db_port}" if db_port != 3306 else db_host

    write_json(root / f"{name}.pbip", {
        "version": "1.0",
        "artifacts": [{"report": {"path": f"{name}.Report"}}],
        "settings": {"enableAutoRecovery": True},
    })
    write_json(model_dir / "definition.pbism", {"version": "4.0", "settings": {}})
    write_utf8(definition / "database.tmdl", "database\n\tcompatibilityLevel: 1567")
    write_utf8(definition / "model.tmdl", tmdl_model())
    write_utf8(definition / "relationships.tmdl", tmdl_relationships())
    for table, columns in TABLE_SCHEMAS.items():
        write_utf8(
            definition / "tables" / f"{table}.tmdl",
            build_table_tmdl(table, columns, mysql_server, db_name),
        )
    write_utf8(definition / "tables" / "_Measures.tmdl", tmdl_measures())

    write_json(report_dir / "definition.pbir", {
        "version": "1.0",
        "datasetReference": {"byPath": {"path": f"../{name}.SemanticModel"}, "byConnection": None},
    })
    sections = [
        section(0, PAGES[0], page_one()),
        section(1, PAGES[1], page_two()),
        section(2, PAGES[2], page_three()),
    ]
    report_config = {
        "version": REPORT_VERSION,
        "themeCollection": {"baseTheme": {"name": THEME_NAME, "version": REPORT_VERSION, "type": 2}},
        "activeSectionIndex": 0,
        "defaultDrillFilterOtherVisuals": True,
    }
    write_json(report_dir / "report.json", {
        "config": json.dumps(report_config, separators=(",", ":")),
        "layoutOptimization": 0,
        "sections": sections,
    })
    result = {
        "pbip_file": root / f"{name}.pbip",
        "semantic_model_dir": model_dir,
        "report_dir": report_dir,
        "pages_created": PAGES,
        "visual_count": sum(len(s["visualContainers"]) for s in sections),
        "table_count": len(TABLE_SCHEMAS),
    }
    print(f"PBIP: {result['pbip_file']}\nPages: {len(PAGES)}\nVisuals: {result['visual_count']}\nMySQL tables/views: {len(TABLE_SCHEMAS)}")
    return result


if __name__ == "__main__":
    run_scaffold_pbip()
