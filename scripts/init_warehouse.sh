#!/usr/bin/env bash
# One-time (and safe-to-repeat) warehouse setup: schemas, tables, calendar,
# and reference dimensions (customers, merchants) from data/reference/.
source "$(dirname "$0")/common.sh"

log INFO "applying DDL to $PGDATABASE@$PGHOST:$PGPORT"
for f in "$SQL_DIR"/ddl/*.sql; do
    "${PSQL[@]}" -f "$f"
    log INFO "applied $(basename "$f")"
done

REF="$DATA_DIR/reference"
"${PSQL[@]}" <<SQL
TRUNCATE staging.customers, staging.merchants;
\copy staging.customers FROM '$REF/customers.csv' WITH (FORMAT csv, HEADER true)
\copy staging.merchants FROM '$REF/merchants.csv' WITH (FORMAT csv, HEADER true)
SQL
"${PSQL[@]}" -f "$SQL_DIR/load/upsert_dimensions.sql"

read -r C M < <("${PSQL[@]}" -At -F' ' -c \
    "SELECT (SELECT COUNT(*) FROM core.dim_customer), (SELECT COUNT(*) FROM core.dim_merchant)")
log INFO "warehouse ready: $C customers, $M merchants"
