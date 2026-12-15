"""Central paths & data-quality thresholds. Override any path with env vars."""
import os

PROJECT_ROOT = os.environ.get(
    "PROJECT_ROOT", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(PROJECT_ROOT, "data"))

LANDING_DIR = os.path.join(DATA_DIR, "landing")      # where the gateway drops files
RAW_DIR = os.path.join(DATA_DIR, "raw")              # immutable copy, partitioned by ds
PROCESSED_DIR = os.path.join(DATA_DIR, "processed")  # clean, typed, ready to load
REJECTS_DIR = os.path.join(DATA_DIR, "rejects")      # quarantined bad rows + reason
REFERENCE_DIR = os.path.join(DATA_DIR, "reference")  # customer & merchant master data

# Batch-level data-quality gates (the pipeline FAILS if breached)
DQ_MIN_ROWS = int(os.environ.get("DQ_MIN_ROWS", 500))
DQ_MAX_REJECT_RATE = float(os.environ.get("DQ_MAX_REJECT_RATE", 0.05))
DQ_MAX_DUPLICATE_RATE = float(os.environ.get("DQ_MAX_DUPLICATE_RATE", 0.03))

# Business rules
MAX_SINGLE_TXN_NGN = 5_000_000   # anything above is treated as a data error
HIGH_RISK_SCORE = 85
VALID_CHANNELS = {"App", "USSD", "POS", "Web"}
VALID_TYPES = {"P2P Transfer", "Merchant Payment", "Bill Payment", "Airtime Purchase",
               "Wallet Top-up", "Cash Withdrawal"}
STATUS_MAP = {"success": "Successful", "successful": "Successful", "00": "Successful",
              "failed": "Failed", "96": "Failed", "reversed": "Reversed"}
