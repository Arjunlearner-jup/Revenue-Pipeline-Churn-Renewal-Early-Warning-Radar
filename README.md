# Revenue Pipeline, Churn & Renewal Early-Warning Radar

A Python pipeline that turns historical Online Retail II transaction workbooks into customer-level revenue summaries, a modeled renewal pipeline, and rule-based churn early-warning signals. It can load results into MySQL, generate an executive PDF, and scaffold a Power BI Project (PBIP).

## Overview

Running `main.py` executes these stages:

1. **Ingest** — reads the two Excel workbooks, normalizes columns, validates transactions, and writes rejected rows to a quarantine CSV.
2. **Enrich** — aggregates orders and customers, assigns account tiers, estimates renewal dates and values, scores churn risk, and creates a pipeline opportunity per customer.
3. **Load** — refreshes MySQL dimensions and fact tables and records a run in `pipeline_run_log`.
4. **Report** — generates `outputs/revenue_radar_pack.pdf` from MySQL or in-memory results.
5. **Scaffold** — generates a starter PBIP semantic model and three report pages under `pbip/`.

## Important limitations

The source workbooks contain historical retail transactions. They do not contain subscription contracts, CRM opportunities, renewal records, or churn labels. Renewal dates and values, sales stages, win probabilities, and churn scores are estimates derived from historical order cadence, order value, inactivity, and spend trends. Treat these as demonstration or prioritization signals, not observed CRM or subscription facts.

The configured snapshot date is December 10, 2011, just after the source data window. Results reflect a historical snapshot, not current customer health. The source has no currency field; monetary amounts are carried through as supplied and should not be compared across currencies without additional currency handling.

The PBIP scaffold creates the semantic model, measures, report metadata, page definitions, and page headers. It is a starter project and does not add fully composed report visuals.

## Source data

Place these files in `data/`:

- `2009-10_details.xlsx` — retail transaction lines from December 2009 through December 2010 (525,461 rows in the supplied workbook).
- `2010-11_details.xlsx` — retail transaction lines from December 2010 through December 2011 (541,910 rows in the supplied workbook).

Each workbook is expected to contain invoice, stock code, description, quantity, invoice date, price, customer ID, and country. The ingestion code reads the first worksheet.

## Requirements

- Python 3.11 or compatible
- MySQL 8.0 or later
- Python packages: `pandas`, `numpy`, `openpyxl`, `SQLAlchemy`, `PyMySQL`, and `fpdf2`
- Power BI Desktop to open the optional PBIP output

Install the Python dependencies:

```powershell
python -m pip install pandas numpy openpyxl sqlalchemy pymysql fpdf2
```

## MySQL configuration

Set these environment variables as needed:

| Variable | Default | Description |
|---|---|---|
| `MYSQL_HOST` | `localhost` | MySQL server host |
| `MYSQL_PORT` | `3306` | MySQL server port |
| `MYSQL_USER` | `root` | MySQL username |
| `MYSQL_PASSWORD` | `arjun123` | Password; set explicitly in your environment |
| `MYSQL_DATABASE` | `revenue_radar_engine` | Database name |

PowerShell example:

```powershell
$env:MYSQL_HOST = "localhost"
$env:MYSQL_PORT = "3306"
$env:MYSQL_USER = "root"
$env:MYSQL_PASSWORD = "your-local-password"
$env:MYSQL_DATABASE = "revenue_radar_engine"
```

The password default in `config.py` is a local development convenience. Set `MYSQL_PASSWORD` explicitly and avoid committing credentials. The MySQL account needs permission to create the database and tables on first use.

## Run

From the project directory:

```powershell
python main.py
```

The loader creates the database if needed and applies `schema.sql` if required tables are missing. To intentionally rebuild the schema:

```powershell
python main.py --init-schema
```

**Schema reinitialization drops and recreates the project tables and views**, including the run log, before loading current results.

Available options:

```text
python main.py [--init-schema] [--skip-mysql] [--skip-report] [--skip-pbip]
```

- `--init-schema` — rebuild MySQL tables and views before loading.
- `--skip-mysql` — skip the database load; report generation uses in-memory results.
- `--skip-report` — skip the executive PDF.
- `--skip-pbip` — skip generating the Power BI scaffold.

Individual stages can also be run directly:

```powershell
python src\ingest.py
python src\enrich_pipeline_churn.py
python src\report.py
```

## Validation and quarantine

Rows are excluded from analytics and recorded in `data/quarantine_rows.csv` when they have a missing invoice, a credit/cancel invoice ID beginning with `C`, an invalid invoice date, non-positive quantity or price, or a missing customer ID. Multiple reasons can be recorded for one row. An empty country is retained as `Unspecified`. Each record includes its source workbook, original row number, source values, processing stage, and rejection reason.

Ingestion regenerates the quarantine CSV. The MySQL loader refreshes current analytical rows on each run while appending run metadata to `pipeline_run_log`. `--init-schema` also resets that run log.

## How customer signals are derived

### Customer summary and tier

Clean line items are grouped into customer invoices. The pipeline calculates order count, units, revenue, average order value, first and last order date, and expected order cadence. Cadence is the median positive gap between distinct order dates, bounded from 15 to 240 days; customers without enough order dates use the 90-day default.

Account tiers use cumulative gross order revenue:

| Tier | Minimum revenue | Base conversion probability |
|---|---:|---:|
| Strategic | 5,000 | 80% |
| Growth | 1,500 | 60% |
| Standard | 0 | 40% |

### Churn risk

The rule-based churn score ranges from 0 to 100. It adds points for order gaps relative to expected cadence, inactivity, declining recent order value, and customers with only one historical order. Scores map to `LOW`, `MEDIUM`, `HIGH`, and `CRITICAL` using thresholds in `config.py` (35, 65, and 85 points).

### Renewal radar and pipeline

Expected renewal date is the last order date plus expected cadence. Renewal value is based on average order value, with a minimum modeled value of 50. Statuses are `ON_TRACK`, `UPCOMING_WINDOW`, `OVERDUE_RENEWAL`, and `CHURN_THREAT`. A pipeline opportunity is generated for each customer and assigned to `AT_RISK_RECOVERY`, `COMMIT`, `BEST_CASE`, or `EARLY_PIPELINE`; weighted value is estimated deal value multiplied by the tier- and stage-adjusted win probability.

Date assumptions and thresholds are defined in `config.py`.

## Outputs and MySQL objects

Generated files:

- `data/quarantine_rows.csv` — validation rejects and reasons.
- `outputs/revenue_radar_pack.pdf` — account count, pipeline value, weighted pipeline, early-warning counts, stage/tier breakdown, and a high/critical churn watchlist.
- `pbip/revenue_radar_engine.pbip` — generated Power BI project pointer.

MySQL tables:

- Dimensions: `dim_date`, `dim_account_tier`, `dim_customer`.
- Facts: `fact_revenue_pipeline`, `fact_renewal_radar`, `fact_churn_signals`.
- Audit: `quarantine_rows`, `pipeline_run_log`.

MySQL views:

- `vw_pipeline_stage_summary` — pipeline totals by stage and account tier.
- `vw_renewal_risk_radar` — renewal counts and values by health status and tier.
- `vw_churn_early_warning` — high- and critical-risk customer watchlist with renewal context.

## Project layout

```text
main.py                         Pipeline entry point
config.py                       Paths, MySQL settings, and scoring assumptions
schema.sql                      MySQL schema, audit tables, and views
src/ingest.py                   Excel ingestion and quarantine logic
src/enrich_pipeline_churn.py    Customer, pipeline, renewal, and churn calculations
src/load_mysql.py               MySQL schema setup and data loading
src/report.py                   Executive PDF generation
src/scaffold_pbip.py            Power BI project scaffold generation
data/                           Source workbooks and quarantine output
outputs/                        Generated PDF report
pbip/                           Generated semantic model and report scaffold
```
