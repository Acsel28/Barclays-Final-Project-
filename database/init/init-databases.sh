#!/bin/sh

set -eu

# Locate the database directory regardless of the current working directory
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
DB_DIR="$(dirname "$SCRIPT_DIR")"
ENV_FILE="$DB_DIR/.env"

# Load environment variables
# Compose supplies credentials directly. For host use, retain support for database/.env.
if [ -z "${COUCHDB_USER:-}" ] || [ -z "${COUCHDB_PASSWORD:-}" ]; then
    if [ ! -f "$ENV_FILE" ]; then
        echo "ERROR: Set COUCHDB_USER/COUCHDB_PASSWORD or provide $ENV_FILE"
        exit 1
    fi
    set -a
    . "$ENV_FILE"
    set +a
fi

# Validate required credentials
: "${COUCHDB_USER:?COUCHDB_USER is missing from .env}"
: "${COUCHDB_PASSWORD:?COUCHDB_PASSWORD is missing from .env}"

COUCH_URL="${COUCHDB_URL:-${COUCH_URL:-http://localhost:5984}}"
AUTH="${COUCHDB_USER}:${COUCHDB_PASSWORD}"

DATABASES="
trades
exceptions
confirmations
workitems
reference_data
audit
idempotency
"

echo "Waiting for CouchDB..."

until curl -fsS -u "$AUTH" "$COUCH_URL/_up" >/dev/null; do
    sleep 3
done

echo "CouchDB is ready."

for DB in $DATABASES; do
    STATUS=$(curl -s -o /dev/null -w "%{http_code}" \
        -u "$AUTH" "$COUCH_URL/$DB")

    if [ "$STATUS" = "404" ]; then
        echo "Creating database: $DB"

        curl -fsS -X PUT \
            -u "$AUTH" \
            "$COUCH_URL/$DB"

    elif [ "$STATUS" = "200" ]; then
        echo "Database already exists: $DB"

    else
        echo "Unexpected response for $DB: $STATUS"
        exit 1
    fi
done

echo "All application databases are ready."


# Create-only MVP reference seeds; existing IDs (including disabled/edited records) are preserved.
SEED_FILE="$SCRIPT_DIR/enrichment-reference-data.json"
if [ -f "$SEED_FILE" ]; then
    SEED_RESPONSE=$( { printf '{"docs":'; cat "$SEED_FILE"; printf '}'; } |
        curl -fsS -u "$AUTH" -H 'Content-Type: application/json' \
            -X POST "$COUCH_URL/reference_data/_bulk_docs" --data-binary @-)
    SEED_ERRORS=$(printf '%s' "$SEED_RESPONSE" |
        grep -o '"error"[[:space:]]*:[[:space:]]*"[^"]*"' |
        grep -v '"conflict"' || true)
    if [ -n "$SEED_ERRORS" ]; then
        echo "Reference seed failed: $SEED_ERRORS"
        exit 1
    fi
    echo "Enrichment references seeded; existing records preserved."
fi
