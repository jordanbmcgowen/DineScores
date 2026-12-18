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
# 2026-12-18: a file import also holds the database for the whole file (26 s
# for the weekly refresh's on 2026-12-17), and every page, card and city list
# read in that time queued and failed: 411 of the 704 restaurant pages that
# answered 503 in a week fell within a minute of a D1 write step. So the file
# goes in through scripts/d1_apply.py first: the same statements, a fraction
# of a second of database time a request, the whole-table rebuilds alone,
# with pauses between that let the queued reads through. Every statement the
# pipeline and the seeds write can be run twice, so when d1_apply.py fails
# part way, or says the file must land whole (it renames or drops a table,
# makes a trigger, controls a transaction), the whole file is imported below
# as before. D1_APPLY=off skips it.
#
# A wrangler import lands whole or not at all, so this appends one marker row
# as the file's last statement: if wrangler fails but the marker is in the
# database, the whole file landed and the import counts as done. No marker =
# a real failure.
#
# Usage: scripts/d1_import.sh <database> <file.sql>
set -uo pipefail

DB="$1"
FILE="$2"

if [ "${D1_APPLY:-on}" != "off" ] && command -v python3 >/dev/null 2>&1; then
  python3 "$(dirname "$0")/d1_apply.py" "$DB" "$FILE"
  RC=$?
  if [ "$RC" -eq 0 ]; then
    exit 0
  fi
  if [ "$RC" -ne 3 ]; then
    echo "::warning title=D1 import::The small-request load of $(basename "$FILE") stopped (exit ${RC}); importing the whole file with wrangler instead."
  fi
fi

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
