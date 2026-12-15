"""
Transform + validate one day's gateway file.

raw/<ds>/gateway_txns_<ds>.csv
    │  standardise → de-duplicate → type-cast → row-level rules → batch-level gates
    ├─► processed/<ds>/transactions_clean.csv   (loaded to the warehouse)
    ├─► rejects/<ds>/transactions_rejected.csv  (quarantined, with reject_reason)
    └─► processed/<ds>/dq_report.json           (metrics; also loaded to audit table)

Raises DataQualityError when a batch-level gate is breached, which fails the
Airflow task, so bad data never reaches the warehouse.

Usage:
    python -m etl.transform --ds 2026-11-01
"""
import argparse
import json
import os
from datetime import datetime, timezone

import pandas as pd

from etl import config as C

COLUMN_MAP = {
    "TransactionRef": "txn_id", "CustomerRef": "customer_id", "MerchantRef": "merchant_id",
    "Timestamp": "txn_ts", "TxnType": "txn_type", "Channel": "channel",
    "AmountKobo": "amount_kobo", "FeeKobo": "fee_kobo", "Status": "status_raw",
    "RiskScore": "risk_score",
}
CLEAN_COLUMNS = ["txn_id", "customer_id", "merchant_id", "txn_ts", "txn_date", "txn_type",
                 "channel", "amount_ngn", "fee_ngn", "status", "risk_score", "is_high_risk",
                 "batch_date"]


class DataQualityError(Exception):
    """Raised when a batch fails a data-quality gate."""


def _paths(ds, raw_dir, processed_dir, rejects_dir):
    compact = ds.replace("-", "")
    return (os.path.join(raw_dir, ds, f"gateway_txns_{compact}.csv"),
            os.path.join(processed_dir, ds),
            os.path.join(rejects_dir, ds))


def load_reference(reference_dir=C.REFERENCE_DIR):
    cust = set(pd.read_csv(os.path.join(reference_dir, "customers.csv"))["customer_id"])
    merch = set(pd.read_csv(os.path.join(reference_dir, "merchants.csv"))["merchant_id"])
    return cust, merch


def standardise(df: pd.DataFrame) -> pd.DataFrame:
    df = df.rename(columns=COLUMN_MAP)
    missing = set(COLUMN_MAP.values()) - set(df.columns)
    if missing:
        raise DataQualityError(f"Schema drift: missing columns {sorted(missing)}")
    df = df[list(COLUMN_MAP.values())].copy()
    for c in df.columns:
        df[c] = df[c].astype(str).str.strip()
    canon = {c.lower(): c for c in C.VALID_CHANNELS}
    df["channel"] = df["channel"].str.lower().map(canon).fillna(df["channel"])
    df["status"] = df["status_raw"].str.lower().map(C.STATUS_MAP)
    df["merchant_id"] = df["merchant_id"].replace({"": None, "nan": None})
    df["customer_id"] = df["customer_id"].replace({"": None, "nan": None})
    df["txn_ts_raw"] = df["txn_ts"]
    df["txn_ts"] = pd.to_datetime(df["txn_ts"], format="%Y-%m-%dT%H:%M:%S", errors="coerce")
    df["amount_ngn"] = pd.to_numeric(df["amount_kobo"], errors="coerce") / 100
    df["fee_ngn"] = pd.to_numeric(df["fee_kobo"], errors="coerce") / 100
    df["risk_score"] = pd.to_numeric(df["risk_score"], errors="coerce")
    return df


def apply_rules(df: pd.DataFrame, ds: str, customers: set, merchants: set) -> pd.Series:
    """Return a Series of reject reasons ('' = row is valid). First failing rule wins."""
    day = pd.Timestamp(ds)
    rules = [
        ("missing_txn_id", df["txn_id"].isin(["", "nan"])),
        ("missing_customer_id", df["customer_id"].isna()),
        ("unknown_customer", df["customer_id"].notna() & ~df["customer_id"].isin(customers)),
        ("bad_timestamp", df["txn_ts"].isna()),
        ("timestamp_out_of_window", df["txn_ts"].notna() &
         ((df["txn_ts"] < day - pd.Timedelta(days=7)) | (df["txn_ts"] >= day + pd.Timedelta(days=1)))),
        ("non_positive_amount", ~(df["amount_ngn"] > 0)),
        ("amount_above_limit", df["amount_ngn"] > C.MAX_SINGLE_TXN_NGN),
        ("invalid_channel", ~df["channel"].isin(C.VALID_CHANNELS)),
        ("invalid_txn_type", ~df["txn_type"].isin(C.VALID_TYPES)),
        ("invalid_status", df["status"].isna()),
        ("missing_merchant_for_payment", df["txn_type"].isin(["Merchant Payment", "Bill Payment"])
         & df["merchant_id"].isna()),
        ("unknown_merchant", df["merchant_id"].notna() & ~df["merchant_id"].isin(merchants)),
    ]
    reason = pd.Series("", index=df.index, dtype=object)
    for name, mask in rules:
        reason = reason.mask((reason == "") & mask.fillna(True), name)
    return reason


def run(ds: str, raw_dir=C.RAW_DIR, processed_dir=C.PROCESSED_DIR, rejects_dir=C.REJECTS_DIR,
        reference_dir=C.REFERENCE_DIR) -> dict:
    raw_path, out_dir, rej_dir = _paths(ds, raw_dir, processed_dir, rejects_dir)
    if not os.path.exists(raw_path) and os.path.exists(raw_path + ".gz"):
        raw_path += ".gz"   # older partitions are gzipped by cleanup.sh; pandas reads them directly
    if not os.path.exists(raw_path):
        raise FileNotFoundError(f"Raw file not found: {raw_path} (did extract run?)")
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(rej_dir, exist_ok=True)

    raw = pd.read_csv(raw_path, dtype=str, keep_default_na=False)
    rows_in = len(raw)

    # 1. exact duplicates (gateway re-sends) then duplicate keys
    exact_dups = int(raw.duplicated().sum())
    raw = raw.drop_duplicates()
    df = standardise(raw)
    key_dups = int(df.duplicated("txn_id").sum())
    df = df.drop_duplicates("txn_id", keep="first")

    # 2. row-level rules
    customers, merchants = load_reference(reference_dir)
    df["reject_reason"] = apply_rules(df, ds, customers, merchants)
    rejected = df[df["reject_reason"] != ""]
    clean = df[df["reject_reason"] == ""].copy()

    # 3. derive fields
    clean["txn_date"] = clean["txn_ts"].dt.date.astype(str)
    clean["txn_ts"] = clean["txn_ts"].dt.strftime("%Y-%m-%d %H:%M:%S")
    clean["fee_ngn"] = clean["fee_ngn"].fillna(0).round(2)
    clean["amount_ngn"] = clean["amount_ngn"].round(2)
    clean["is_high_risk"] = (clean["risk_score"] >= C.HIGH_RISK_SCORE).astype(int)
    clean["batch_date"] = ds
    clean = clean[CLEAN_COLUMNS]

    clean_path = os.path.join(out_dir, "transactions_clean.csv")
    clean.to_csv(clean_path, index=False)
    rejected.drop(columns=["txn_ts"]).to_csv(
        os.path.join(rej_dir, "transactions_rejected.csv"), index=False)

    # 4. report + batch gates
    rows_valid = len(clean)
    reject_rate = len(rejected) / max(1, rows_in - exact_dups - key_dups)
    dup_rate = (exact_dups + key_dups) / max(1, rows_in)
    report = {
        "ds": ds,
        "run_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "rows_in": rows_in,
        "exact_duplicates_removed": exact_dups,
        "key_duplicates_removed": key_dups,
        "rows_rejected": int(len(rejected)),
        "rows_valid": rows_valid,
        "reject_rate": round(reject_rate, 5),
        "duplicate_rate": round(dup_rate, 5),
        "late_arriving_rows": int((clean["txn_date"] != ds).sum()),
        "reject_reasons": {k: int(v) for k, v in rejected["reject_reason"].value_counts().items()},
        "tpv_successful_ngn": float(clean.loc[clean.status == "Successful", "amount_ngn"].sum().round(2)),
        "null_rate_merchant_id": round(float(clean["merchant_id"].isna().mean()), 4),
        "gates": {},
    }
    gates = {
        "min_rows": (rows_valid >= C.DQ_MIN_ROWS, f"{rows_valid} valid rows (min {C.DQ_MIN_ROWS})"),
        "max_reject_rate": (reject_rate <= C.DQ_MAX_REJECT_RATE,
                            f"reject rate {reject_rate:.2%} (max {C.DQ_MAX_REJECT_RATE:.0%})"),
        "max_duplicate_rate": (dup_rate <= C.DQ_MAX_DUPLICATE_RATE,
                               f"duplicate rate {dup_rate:.2%} (max {C.DQ_MAX_DUPLICATE_RATE:.0%})"),
    }
    report["gates"] = {k: {"passed": bool(ok), "detail": msg} for k, (ok, msg) in gates.items()}
    report["status"] = "passed" if all(ok for ok, _ in gates.values()) else "failed"
    with open(os.path.join(out_dir, "dq_report.json"), "w") as f:
        json.dump(report, f, indent=2)

    if report["status"] == "failed":
        failed = [f"{k}: {v['detail']}" for k, v in report["gates"].items() if not v["passed"]]
        raise DataQualityError(f"[{ds}] data-quality gate(s) failed → " + "; ".join(failed))
    return report


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", required=True)
    a = ap.parse_args()
    r = run(a.ds)
    print(json.dumps({k: r[k] for k in ("ds", "rows_in", "rows_valid", "rows_rejected",
                                        "reject_rate", "status")}))
