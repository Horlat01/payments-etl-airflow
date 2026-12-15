#!/usr/bin/env bash
# Housekeeping / retention:
#   raw/        gzip partitions older than COMPRESS_AFTER_DAYS (default 7); keep forever
#   processed/  delete partitions older than PROCESSED_RETENTION_DAYS (default 30)
#   rejects/    delete partitions older than REJECTS_RETENTION_DAYS (default 90)
#   logs/       rotate pipeline.log when > 10 MB
# Usage: cleanup.sh YYYY-MM-DD   (ages are measured from the logical date, so backfills behave)
source "$(dirname "$0")/common.sh"

DS="${1:-}"; validate_ds "$DS"
COMPRESS_AFTER_DAYS="${COMPRESS_AFTER_DAYS:-7}"
PROCESSED_RETENTION_DAYS="${PROCESSED_RETENTION_DAYS:-30}"
REJECTS_RETENTION_DAYS="${REJECTS_RETENTION_DAYS:-90}"

age_days() { echo $(( ( $(date -d "$DS" +%s) - $(date -d "$1" +%s) ) / 86400 )); }

for dir in "$DATA_DIR"/raw/*/; do
    [[ -d "$dir" ]] || continue
    part="$(basename "$dir")"
    [[ "$part" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || continue
    if (( $(age_days "$part") > COMPRESS_AFTER_DAYS )); then
        for f in "$dir"*.csv; do
            [[ -f "$f" ]] || continue
            chmod u+w "$f"; gzip -9 "$f"; chmod a-w "$f.gz"
            log INFO "compressed raw/$part/$(basename "$f")"
        done
    fi
done

purge() {  # purge ZONE RETENTION
    local zone="$1" keep="$2" n=0
    for dir in "$DATA_DIR/$zone"/*/; do
        [[ -d "$dir" ]] || continue
        part="$(basename "$dir")"
        [[ "$part" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || continue
        if (( $(age_days "$part") > keep )); then rm -rf -- "$dir"; n=$((n + 1)); fi
    done
    log INFO "$zone: removed $n partition(s) older than $keep days"
}
purge processed "$PROCESSED_RETENTION_DAYS"
purge rejects "$REJECTS_RETENTION_DAYS"

LOGF="$LOG_DIR/pipeline.log"
if [[ -f "$LOGF" ]] && (( $(stat -c %s "$LOGF") > 10485760 )); then
    mv "$LOGF" "$LOGF.$(date +%Y%m%d%H%M%S)" && gzip "$LOGF".* 2>/dev/null || true
    log INFO "rotated pipeline.log"
fi
