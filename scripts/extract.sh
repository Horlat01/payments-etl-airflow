#!/usr/bin/env bash
# Extract: move the gateway's daily file from landing/ into the immutable raw/ zone.
#   - fails fast if the file hasn't arrived (Airflow retries / sensor handle waiting)
#   - verifies the MD5 checksum shipped alongside the file
#   - verifies the header (schema-drift guard)
#   - idempotent: re-running for a ds with an identical raw copy is a no-op
# Usage: extract.sh YYYY-MM-DD
source "$(dirname "$0")/common.sh"

DS="${1:-}"; validate_ds "$DS"
COMPACT="${DS//-/}"
FILE="gateway_txns_${COMPACT}.csv"
LANDING="$DATA_DIR/landing"
RAW_DIR="$DATA_DIR/raw/$DS"
EXPECTED_HEADER="TransactionRef,CustomerRef,MerchantRef,Timestamp,TxnType,Channel,AmountKobo,FeeKobo,Status,RiskScore"

# Already extracted with the same content? -> no-op (safe re-runs)
if [[ ( -f "$RAW_DIR/$FILE" || -f "$RAW_DIR/$FILE.gz" ) && ! -f "$LANDING/$FILE" ]]; then
    log INFO "$FILE already in raw zone and no new delivery; nothing to do"
    exit 0
fi

[[ -f "$LANDING/$FILE" ]]     || { log WARN "$FILE not yet in landing zone"; exit 2; }
[[ -f "$LANDING/$FILE.md5" ]] || die "checksum file $FILE.md5 missing"

log INFO "verifying checksum for $FILE"
( cd "$LANDING" && md5sum --quiet -c "$FILE.md5" ) || die "checksum mismatch for $FILE (corrupt/partial upload)"

HEADER="$(head -n 1 "$LANDING/$FILE" | tr -d '\r')"
[[ "$HEADER" == "$EXPECTED_HEADER" ]] || die "schema drift in $FILE. Got header: $HEADER"

ROWS=$(( $(wc -l < "$LANDING/$FILE") - 1 ))
(( ROWS > 0 )) || die "$FILE is empty"

mkdir -p "$RAW_DIR" "$LANDING/_processed"
if [[ -f "$RAW_DIR/$FILE" ]] && ! cmp -s "$LANDING/$FILE" "$RAW_DIR/$FILE"; then
    [[ "${FORCE:-0}" == "1" ]] || die "a different $FILE already exists in raw/ (set FORCE=1 to replace)"
    log WARN "FORCE=1: replacing existing raw file for $DS"
fi
cp -p "$LANDING/$FILE" "$LANDING/$FILE.md5" "$RAW_DIR/"
chmod a-w "$RAW_DIR/$FILE"   # raw zone is immutable
mv -f "$LANDING/$FILE" "$LANDING/$FILE.md5" "$LANDING/_processed/"

log INFO "extracted $FILE -> raw/$DS ($ROWS rows, $(du -h "$RAW_DIR/$FILE" | cut -f1))"
