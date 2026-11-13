#!/bin/sh

set -eu

# Locate the database directory regardless of the current working directory
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
DB_DIR="$(dirname "$SCRIPT_DIR")"
ENV_FILE="$DB_DIR/.env"

# Load environment variables
if [ ! -f "$ENV_FILE" ]; then
    echo "ERROR: .env file not found at $ENV_FILE"
    exit 1
fi

set -a
. "$ENV_FILE"
set +a

# Validate required credentials
: "${COUCHDB_USER:?COUCHDB_USER is missing from .env}"
: "${COUCHDB_PASSWORD:?COUCHDB_PASSWORD is missing from .env}"

COUCH_URL="${COUCH_URL:-http://localhost:5984}"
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
