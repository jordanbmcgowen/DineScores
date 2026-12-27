#!/usr/bin/env bash
# Rebase a refresh run's data commit onto main and push it.
#
# public/data.js is one line, so any change main took while the run was
# going (a pull request that patched data.js, a storefront-pins apply)
# conflicts with the run's data.js. Until 2026-12-10 that failed the run's
# commit after D1 had already taken its rows: the 2026-12-10 school and
# hospital backfill (run 48484507907) lost its data.js that way to three
# pull requests merged mid-run. Now:
#   public/data.js              main's file, with this run's records merged
#                               into it again (--input-records), the way the
#                               run merged them into the file it started from
#   data/source_freshness.json  a three-way JSON merge (scripts/merge_json_3way.py:
#                               what either side changed, the run's value
#                               where both did)
#   data/louisiana_notices.json the same merge (each run adds the notices it
#                               read; both runs' additions are kept)
#   anything else               the rebase is aborted and the step fails, as
#                               before
# A push that loses a race with another push is retried from the top (three
# tries in all).
#
# Usage: push_refresh_commit.sh RECORDS_FILE
#   RECORDS_FILE  the run's --output-records file. Without it a data.js
#                 conflict fails the step.
# REMERGE_CMD (tests only) replaces the pipeline call that re-merges data.js.
set -uo pipefail

RECORDS="${1:-}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REMERGE_OUTPUT="${REMERGE_OUTPUT:-/tmp/remerge_data.json}"

rebase_in_progress() {
  [ -d "$(git rev-parse --git-path rebase-merge)" ] || [ -d "$(git rev-parse --git-path rebase-apply)" ]
}

remerge_data_js() {
  if [ -n "${REMERGE_CMD:-}" ]; then
    bash -c "$REMERGE_CMD"
    return
  fi
  # No --cities: nothing is fetched. No --freshness-file and no D1 SQL:
  # both are already done. JEV_MODE is unset here, and the records carry the
  # run's Jev reading, so Jev is not asked again.
  python3 dinescores_pipeline.py --mode weekly \
    --input-records "$RECORDS" \
    --merge-existing-data-js public/data.js \
    --output-data-js public/data.js \
    --output "$REMERGE_OUTPUT" || return 1
  # The earlier visits the run's new embedded records took from D1
  # (scripts/d1_fill_history.py --save-fill): applied again, nothing asked.
  # It fails open, leaving the re-merged file as it is.
  if [ -n "${HISTORY_FILL:-}" ] && [ -s "$HISTORY_FILL" ]; then
    python3 "$HERE/d1_fill_history.py" --data-js public/data.js --fill "$HISTORY_FILL"
  fi
}

resolve_conflicts() {
  local f files
  files="$(git diff --name-only --diff-filter=U)"
  for f in $files; do
    case "$f" in
      public/data.js)
        if [ -z "$RECORDS" ] || [ ! -s "$RECORDS" ]; then
          echo "::error::public/data.js changed on main during the run and this run's records file is missing; cannot re-merge."
          return 1
        fi
        echo "public/data.js changed on main during the run: merging this run's records into main's file."
        # In a rebase, "ours" is the branch being rebased onto: main.
        git checkout --ours -- public/data.js || return 1
        remerge_data_js || { echo "::error::re-merging this run's records into main's data.js failed."; return 1; }
        git add public/data.js || return 1
        ;;
      data/source_freshness.json|data/louisiana_notices.json)
        echo "$f changed on main during the run: three-way merge."
        local tmp
        tmp="$(mktemp -d)"
        git show ":1:$f" > "$tmp/base.json" 2>/dev/null || : > "$tmp/base.json"
        git show ":2:$f" > "$tmp/main.json" || return 1
        git show ":3:$f" > "$tmp/run.json" || return 1
        python3 "$HERE/merge_json_3way.py" "$tmp/base.json" "$tmp/main.json" "$tmp/run.json" "$f" || return 1
        rm -rf "$tmp"
        git add "$f" || return 1
        ;;
      *)
        echo "::error::$f changed on main during the run and conflicts with this run's commit."
        return 1
        ;;
    esac
  done
}

finish_rebase() {
  # Resolve each stop of the rebase until it is done.
  while rebase_in_progress; do
    if [ -z "$(git diff --name-only --diff-filter=U)" ]; then
      echo "::error::the rebase stopped without a conflict to resolve."
      return 1
    fi
    resolve_conflicts || return 1
    GIT_EDITOR=true git rebase --continue || true
  done
}

for attempt in 1 2 3 4 5; do
  if ! git pull --rebase --autostash origin main; then
    if ! rebase_in_progress; then
      echo "::error::git pull --rebase failed before the rebase started."
      exit 1
    fi
    if ! finish_rebase; then
      git rebase --abort || true
      exit 1
    fi
  fi
  if git push origin HEAD:main; then
    exit 0
  fi
  echo "Push refused (main moved again); trying again ($attempt of 5)."
done
echo "::error::could not push after five tries."
exit 1
