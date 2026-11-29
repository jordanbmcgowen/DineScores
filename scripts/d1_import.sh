#!/usr/bin/env bash
# Import one SQL file into the remote D1 database, and tell a real failure
# from wrangler losing track of an import that finished.
#
# 2026-11-29: the weekly refresh's import ran to its last statement (the city
# index was rebuilt at 22:10:48, 47,546 restaurants updated) and wrangler then
# exited 1 with "Not currently importing anything" while polling for the end.
# The workflow read that as a failed D1 update and held back data.js and the
# freshness file for a week.
#
# D1 file imports are atomic, so this appends one marker row as the file's
# last statement: if wrangler fails but the marker is in the database, the
# whole file landed and the import counts as done. No marker = a real failure.
#
# Usage: scripts/d1_import.sh <database> <file.sql>
set -uo pipefail

DB="$1"
FILE="$2"
MARK="import-$(date -u +%Y%m%dT%H%M%SZ)-$$-${RANDOM}"

{
  echo
  echo "CREATE TABLE IF NOT EXISTS import_marks (id TEXT PRIMARY KEY, file TEXT, at TEXT);"
  echo "INSERT OR REPLACE INTO import_marks (id, file, at) VALUES ('${MARK}', '$(basename "$FILE")', datetime('now'));"
} >> "$FILE"

if npx --yes wrangler@4 d1 execute "$DB" --remote -y --file "$FILE"; then
  exit 0
fi

echo "wrangler reported a failure; checking whether the import landed anyway (marker ${MARK})"
for attempt in 1 2 3; do
  sleep 20
  OUT=$(npx --yes wrangler@4 d1 execute "$DB" --remote -y --json \
        --command "SELECT COUNT(*) AS n FROM import_marks WHERE id = '${MARK}'" 2>/dev/null) || continue
  N=$(printf '%s' "$OUT" | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["results"][0]["n"])' 2>/dev/null) || continue
  if [ "$N" = "1" ]; then
    echo "::warning title=D1 import::wrangler exited with an error, but the whole file is in D1 (its last statement, marker ${MARK}, is there). Treating the import as done."
    exit 0
  fi
  echo "Marker not found: the import did not land."
  exit 1
done
echo "Could not check the marker; treating the import as failed."
exit 1
