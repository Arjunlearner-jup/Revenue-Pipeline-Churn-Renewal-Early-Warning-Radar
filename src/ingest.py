from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pandas as pd

import config


@dataclass
class IngestResult:
    raw_rows_read: int
    clean_rows_count: int
    quarantined_rows_count: int
    clean_lines_df: pd.DataFrame
    quarantine_df: pd.DataFrame


QUARANTINE_COLS = [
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


def _normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    rename_map = {
        "Invoice": "invoice_raw",
        "InvoiceNo": "invoice_raw",
        "StockCode": "stock_code_raw",
        "Description": "description_raw",
        "Quantity": "quantity_raw",
        "InvoiceDate": "invoice_date_raw",
        "Price": "price_raw",
        "UnitPrice": "price_raw",
        "Customer ID": "customer_id_raw",
        "CustomerID": "customer_id_raw",
        "Country": "country_raw",
    }
    cleaned_cols = {col: str(col).strip() for col in df.columns}
    df = df.rename(columns=cleaned_cols)
    return df.rename(columns=rename_map)


def run_ingest() -> IngestResult:
    config.ensure_directories()

    frames: list[pd.DataFrame] = []
    for path in config.INPUT_FILES:
        file_path = Path(path)
        if not file_path.exists():
            raise FileNotFoundError(f"Input file not found: {file_path}")

        df = pd.read_excel(
            file_path,
            dtype=str,
            engine="openpyxl",
        )
        df = _normalize_columns(df)
        for col in [
            "invoice_raw",
            "stock_code_raw",
            "description_raw",
            "quantity_raw",
            "invoice_date_raw",
            "price_raw",
            "customer_id_raw",
            "country_raw",
        ]:
            if col not in df.columns:
                df[col] = pd.NA

        df["source_file"] = file_path.name
        df["source_row_num"] = df.index + 2  # +2 accounts for 1-based indexing and header row
        frames.append(df)

    raw_df = pd.concat(frames, ignore_index=True)
    raw_rows_read = int(len(raw_df))

    inv_str = raw_df["invoice_raw"].fillna("").astype(str).str.strip().str.upper()
    cust_str = raw_df["customer_id_raw"].fillna("").astype(str).str.strip()
    cust_str = cust_str.str.replace(r"\.0$", "", regex=True)
    country_str = raw_df["country_raw"].fillna("").astype(str).str.strip()

    qty_num = pd.to_numeric(raw_df["quantity_raw"], errors="coerce")
    price_num = pd.to_numeric(raw_df["price_raw"], errors="coerce")
    inv_dt = pd.to_datetime(raw_df["invoice_date_raw"], errors="coerce")

    reasons: list[str] = []
    for i in range(raw_rows_read):
        r: list[str] = []
        if not inv_str.iloc[i]:
            r.append("MISSING_INVOICE")
        elif inv_str.iloc[i].startswith("C"):
            r.append("CREDIT_OR_CANCELLED_INVOICE")

        if pd.isna(inv_dt.iloc[i]):
            r.append("INVALID_INVOICE_DATE")

        if pd.isna(qty_num.iloc[i]) or qty_num.iloc[i] <= 0:
            r.append("NON_POSITIVE_QUANTITY")

        if pd.isna(price_num.iloc[i]) or price_num.iloc[i] <= 0:
            r.append("NON_POSITIVE_PRICE")

        if not cust_str.iloc[i]:
            r.append("MISSING_CUSTOMER_ID")

        reasons.append("; ".join(r))

    reason_series = pd.Series(reasons, index=raw_df.index)
    quarantine_mask = reason_series != ""

    quarantine_df = pd.DataFrame(
        {
            "source_file": raw_df.loc[quarantine_mask, "source_file"],
            "source_row_num": raw_df.loc[quarantine_mask, "source_row_num"],
            "raw_invoice": raw_df.loc[quarantine_mask, "invoice_raw"],
            "raw_stock_code": raw_df.loc[quarantine_mask, "stock_code_raw"],
            "raw_description": raw_df.loc[quarantine_mask, "description_raw"],
            "raw_quantity": raw_df.loc[quarantine_mask, "quantity_raw"],
            "raw_invoice_date": raw_df.loc[quarantine_mask, "invoice_date_raw"],
            "raw_price": raw_df.loc[quarantine_mask, "price_raw"],
            "raw_customer_id": raw_df.loc[quarantine_mask, "customer_id_raw"],
            "raw_country": raw_df.loc[quarantine_mask, "country_raw"],
            "quarantine_stage": "INGEST_RADAR_ELIGIBILITY",
            "quarantine_reason": reason_series.loc[quarantine_mask],
        },
        columns=QUARANTINE_COLS,
    )

    clean_df = pd.DataFrame(
        {
            "invoice_id": inv_str.loc[~quarantine_mask],
            "customer_id": cust_str.loc[~quarantine_mask],
            "country": country_str.loc[~quarantine_mask].replace("", "Unspecified"),
            "stock_code": (
                raw_df.loc[~quarantine_mask, "stock_code_raw"]
                .fillna("")
                .astype(str)
                .str.strip()
                .str.upper()
            ),
            "invoice_dt": inv_dt.loc[~quarantine_mask],
            "invoice_date": inv_dt.loc[~quarantine_mask].dt.date,
            "quantity": qty_num.loc[~quarantine_mask].astype(int),
            "unit_price": price_num.loc[~quarantine_mask].astype(float),
        }
    )
    clean_df["line_amount"] = (clean_df["quantity"] * clean_df["unit_price"]).round(2)

    config.QUARANTINE_CSV_PATH.parent.mkdir(parents=True, exist_ok=True)
    quarantine_df.to_csv(config.QUARANTINE_CSV_PATH, index=False, encoding="utf-8-sig")

    return IngestResult(
        raw_rows_read=raw_rows_read,
        clean_rows_count=int(len(clean_df)),
        quarantined_rows_count=int(len(quarantine_df)),
        clean_lines_df=clean_df.reset_index(drop=True),
        quarantine_df=quarantine_df.reset_index(drop=True),
    )


if __name__ == "__main__":
    res = run_ingest()
    print(
        f"Ingested raw={res.raw_rows_read:,} | clean={res.clean_rows_count:,} | "
        f"quarantined={res.quarantined_rows_count:,}"
    )
    print(f"Quarantine log written to: {config.QUARANTINE_CSV_PATH}")