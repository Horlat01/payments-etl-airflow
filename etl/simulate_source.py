"""
Simulates the upstream payment gateway dropping one settlement file per day.

Real gateways send messy files, so this one does too: on purpose it injects
duplicates, missing keys, negative amounts, bad timestamps, inconsistent
casing/whitespace, unknown customers and late-arriving (previous-day) records.

Writes:
    data/landing/gateway_txns_<YYYYMMDD>.csv
    data/landing/gateway_txns_<YYYYMMDD>.csv.md5   (checksum the extract step verifies)

Usage:
    python -m etl.simulate_source --ds 2026-11-01
"""
import argparse
import hashlib
import os

import numpy as np
import pandas as pd

from etl.config import LANDING_DIR, REFERENCE_DIR

TYPES = ["P2P Transfer", "Merchant Payment", "Bill Payment", "Airtime Purchase",
         "Wallet Top-up", "Cash Withdrawal"]
TYPE_W = [0.34, 0.22, 0.12, 0.16, 0.10, 0.06]
CHANNELS = ["App", "USSD", "POS", "Web"]
CHANNEL_W = [0.56, 0.22, 0.16, 0.06]
FAIL_P = {"App": 0.025, "USSD": 0.085, "POS": 0.05, "Web": 0.04}
STATUS_VARIANTS = {"Successful": ["SUCCESS", "Successful", "successful", "00"],
                   "Failed": ["FAILED", "Failed", "failed", "96"],
                   "Reversed": ["REVERSED", "Reversed"]}


def landing_path(ds: str) -> str:
    return os.path.join(LANDING_DIR, f"gateway_txns_{ds.replace('-', '')}.csv")


def simulate(ds: str, base_volume: int = 1500) -> pd.DataFrame:
    day = pd.Timestamp(ds)
    rng = np.random.default_rng(int(day.strftime("%Y%m%d")))  # reproducible per day
    customers = pd.read_csv(os.path.join(REFERENCE_DIR, "customers.csv"))["customer_id"].values
    merchants = pd.read_csv(os.path.join(REFERENCE_DIR, "merchants.csv"))["merchant_id"].values

    weekend = day.dayofweek >= 5
    n = int(rng.poisson(base_volume * (0.85 if weekend else 1.0) * (1.25 if day.day >= 25 else 1.0)))

    hour_w = np.array([1.2, .8, .6, .5, .6, 1.2, 2.5, 4, 5.5, 6, 6.2, 6.5,
                       7, 6.8, 6.3, 6, 6.2, 6.8, 7.2, 6.8, 5.5, 4.2, 3, 2])
    secs = rng.choice(24, n, p=hour_w / hour_w.sum()) * 3600 + rng.integers(0, 3600, n)
    ts = day + pd.to_timedelta(secs, unit="s")

    ttype = rng.choice(TYPES, n, p=TYPE_W)
    channel = rng.choice(CHANNELS, n, p=CHANNEL_W)
    channel = np.where(ttype == "Cash Withdrawal", "POS", channel)
    amount = np.round(np.exp(rng.normal(np.log(12_000), 1.0, n)), -1)
    amount = np.where(ttype == "Airtime Purchase", rng.choice([100, 200, 500, 1000, 2000], n), amount)
    merchant = np.where(np.isin(ttype, ["Merchant Payment", "Bill Payment"]),
                        rng.choice(merchants, n), "")
    risk = np.clip(rng.beta(1.5, 12, n) * 100 + (channel == "Web") * 8 + (amount > 100_000) * 25, 0, 100).round(1)
    failed = rng.random(n) < np.vectorize(FAIL_P.get)(channel)
    status = np.where(failed, "Failed", "Successful")
    status = np.where((~failed) & (rng.random(n) < 0.006), "Reversed", status)
    fee = np.where(status == "Successful",
                   np.select([ttype == "P2P Transfer", ttype == "Bill Payment", ttype == "Cash Withdrawal",
                              ttype == "Merchant Payment"],
                             [np.where(amount > 5000, 25, 0), 100, 100, np.minimum(amount * .005, 1000)], 0), 0)

    df = pd.DataFrame({
        "TransactionRef": [f"GW{day.strftime('%y%m%d')}{i:06d}" for i in range(n)],
        "CustomerRef": rng.choice(customers, n),
        "MerchantRef": merchant,
        "Timestamp": ts.strftime("%Y-%m-%dT%H:%M:%S"),
        "TxnType": ttype,
        "Channel": channel,
        "AmountKobo": (amount * 100).astype(np.int64),   # gateway sends minor units
        "FeeKobo": (np.asarray(fee) * 100).round().astype(np.int64),
        "Status": [rng.choice(STATUS_VARIANTS[s]) for s in status],
        "RiskScore": risk,
    })

    # ---------------- suspicious behaviour the fraud rules should catch -----------
    sus = rng.choice(n, max(1, int(n * 0.003)), replace=False)       # gateway flags as high risk
    df.loc[sus, "RiskScore"] = rng.uniform(86, 99, len(sus)).round(1)
    df.loc[sus, "AmountKobo"] = df.loc[sus, "AmountKobo"] * 4
    for _ in range(int(rng.integers(1, 4))):                         # velocity bursts (card testing)
        cust = rng.choice(customers)
        start = day + pd.Timedelta(hours=int(rng.integers(0, 23)))
        burst = df.sample(int(rng.integers(5, 9)), random_state=int(rng.integers(1e9))).copy()
        burst["TransactionRef"] = [f"GW{day.strftime('%y%m%d')}B{rng.integers(1e8):08d}" for _ in range(len(burst))]
        burst["CustomerRef"] = cust
        burst["Timestamp"] = [(start + pd.Timedelta(minutes=int(m))).strftime("%Y-%m-%dT%H:%M:%S")
                              for m in sorted(rng.integers(0, 40, len(burst)))]
        burst["TxnType"], burst["Channel"], burst["MerchantRef"] = "P2P Transfer", "Web", ""
        df = pd.concat([df, burst], ignore_index=True)
    n = len(df)

    # ---------------- inject realistic dirt ----------------
    def pick(frac):
        return rng.choice(n, max(1, int(n * frac)), replace=False)

    df.loc[pick(0.004), "CustomerRef"] = ""                          # missing key
    df.loc[pick(0.002), "CustomerRef"] = "C999999"                   # unknown customer
    neg = pick(0.003); df.loc[neg, "AmountKobo"] = -df.loc[neg, "AmountKobo"]  # negative amount
    messy = pick(0.05)
    df.loc[messy, "Channel"] = [f"  {c.lower()} " for c in df.loc[messy, "Channel"]]
    late = pick(0.01)                                                # late-arriving yesterday records
    df.loc[late, "Timestamp"] = (pd.to_datetime(df.loc[late, "Timestamp"]) - pd.Timedelta(days=1)
                                 ).dt.strftime("%Y-%m-%dT%H:%M:%S")
    df.loc[pick(0.002), "Timestamp"] = "31/02/2026 25:61"            # unparseable timestamp
    dups = df.loc[pick(0.01)]                                        # exact duplicate rows
    df = pd.concat([df, dups]).sample(frac=1, random_state=int(day.strftime("%Y%m%d")) % 2**31)
    return df.reset_index(drop=True)


def write_landing(ds: str) -> str:
    os.makedirs(LANDING_DIR, exist_ok=True)
    path = landing_path(ds)
    simulate(ds).to_csv(path, index=False)
    with open(path, "rb") as f:
        digest = hashlib.md5(f.read()).hexdigest()
    with open(path + ".md5", "w") as f:
        f.write(f"{digest}  {os.path.basename(path)}\n")
    return path


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", required=True, help="logical date YYYY-MM-DD")
    a = ap.parse_args()
    print(write_landing(a.ds))
