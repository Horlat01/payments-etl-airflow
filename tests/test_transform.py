"""Unit tests for the transform/validation step (no database needed)."""
import json
import os

import pandas as pd
import pytest

from etl import transform

HEADER = ["TransactionRef", "CustomerRef", "MerchantRef", "Timestamp", "TxnType", "Channel",
          "AmountKobo", "FeeKobo", "Status", "RiskScore"]
DS = "2026-11-01"


@pytest.fixture
def dirs(tmp_path):
    ref = tmp_path / "reference"
    ref.mkdir()
    pd.DataFrame({"customer_id": ["C1", "C2"], "signup_date": ["2026-01-01"] * 2}).to_csv(ref / "customers.csv", index=False)
    pd.DataFrame({"merchant_id": ["M1"], "merchant_name": ["Shop"], "category": ["Groceries"]}).to_csv(ref / "merchants.csv", index=False)
    return {k: str(tmp_path / k) for k in ("raw", "processed", "rejects", "reference")}


def write_raw(dirs, rows):
    d = os.path.join(dirs["raw"], DS)
    os.makedirs(d, exist_ok=True)
    pd.DataFrame(rows, columns=HEADER).to_csv(os.path.join(d, "gateway_txns_20261101.csv"), index=False)


def good(i, **over):
    row = dict(TransactionRef=f"T{i}", CustomerRef="C1", MerchantRef="", Timestamp="2026-11-01T10:00:00",
               TxnType="P2P Transfer", Channel="App", AmountKobo="1000000", FeeKobo="2500",
               Status="SUCCESS", RiskScore="10")
    row.update(over)
    return [row[h] for h in HEADER]


def run(dirs):
    return transform.run(DS, dirs["raw"], dirs["processed"], dirs["rejects"], dirs["reference"])


@pytest.fixture(autouse=True)
def lenient_gates(monkeypatch):
    monkeypatch.setattr(transform.C, "DQ_MIN_ROWS", 1)
    monkeypatch.setattr(transform.C, "DQ_MAX_REJECT_RATE", 1.0)
    monkeypatch.setattr(transform.C, "DQ_MAX_DUPLICATE_RATE", 1.0)


def test_clean_rows_are_typed_and_standardised(dirs):
    write_raw(dirs, [good(1, Channel="  ussd ", Status="00", RiskScore="90")])
    report = run(dirs)
    out = pd.read_csv(os.path.join(dirs["processed"], DS, "transactions_clean.csv"))
    r = out.iloc[0]
    assert report["rows_valid"] == 1
    assert r.channel == "USSD"                 # whitespace + casing fixed
    assert r.status == "Successful"            # gateway code '00' mapped
    assert r.amount_ngn == 10_000.00           # kobo -> naira
    assert r.fee_ngn == 25.00
    assert r.is_high_risk == 1
    assert r.txn_date == DS


def test_duplicates_removed(dirs):
    row = good(1)
    write_raw(dirs, [row, row, good(1, AmountKobo="999")])  # exact dup + same key
    report = run(dirs)
    assert report["exact_duplicates_removed"] == 1
    assert report["key_duplicates_removed"] == 1
    assert report["rows_valid"] == 1


@pytest.mark.parametrize("override,reason", [
    (dict(CustomerRef=""), "missing_customer_id"),
    (dict(CustomerRef="C404"), "unknown_customer"),
    (dict(Timestamp="31/02/2026 25:61"), "bad_timestamp"),
    (dict(Timestamp="2026-10-01T10:00:00"), "timestamp_out_of_window"),
    (dict(AmountKobo="-500"), "non_positive_amount"),
    (dict(AmountKobo="900000000"), "amount_above_limit"),
    (dict(Channel="Fax"), "invalid_channel"),
    (dict(Status="???"), "invalid_status"),
    (dict(TxnType="Merchant Payment", MerchantRef=""), "missing_merchant_for_payment"),
    (dict(TxnType="Merchant Payment", MerchantRef="M999"), "unknown_merchant"),
])
def test_row_rules_quarantine_bad_rows(dirs, override, reason):
    write_raw(dirs, [good(1), good(2, **override)])
    report = run(dirs)
    assert report["rows_valid"] == 1
    assert report["reject_reasons"] == {reason: 1}
    rej = pd.read_csv(os.path.join(dirs["rejects"], DS, "transactions_rejected.csv"))
    assert rej.reject_reason.tolist() == [reason]


def test_late_arriving_rows_kept_and_counted(dirs):
    write_raw(dirs, [good(1), good(2, Timestamp="2026-10-31T23:50:00")])
    report = run(dirs)
    assert report["rows_valid"] == 2
    assert report["late_arriving_rows"] == 1


def test_batch_gate_failure_raises_and_writes_report(dirs, monkeypatch):
    monkeypatch.setattr(transform.C, "DQ_MAX_REJECT_RATE", 0.05)
    write_raw(dirs, [good(1), good(2, CustomerRef="")])   # 50% rejected
    with pytest.raises(transform.DataQualityError, match="max_reject_rate"):
        transform.run(DS, dirs["raw"], dirs["processed"], dirs["rejects"], dirs["reference"])
    with open(os.path.join(dirs["processed"], DS, "dq_report.json")) as f:
        assert json.load(f)["status"] == "failed"


def test_schema_drift_detected(dirs):
    d = os.path.join(dirs["raw"], DS)
    os.makedirs(d)
    pd.DataFrame({"TransactionRef": ["T1"], "Foo": [1]}).to_csv(os.path.join(d, "gateway_txns_20261101.csv"), index=False)
    with pytest.raises(transform.DataQualityError, match="Schema drift"):
        run(dirs)


def test_missing_raw_file(dirs):
    with pytest.raises(FileNotFoundError):
        run(dirs)
