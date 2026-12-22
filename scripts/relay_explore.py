"""Temporary: run the FDACS reader through the branch relay (probe branch only)."""
import json
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

logging.basicConfig(level=logging.INFO, format='%(message)s')
OUT = 'relay_explore'
os.makedirs(OUT, exist_ok=True)
dp._FETCH_DEADLINE = None
os.environ['BACKFILL_UNTIL_DATE'] = '2026-12-12'
recs = dp.fetch_fdacs(since_date='2026-12-08', counties=['Orange', 'Miami-Dade', 'Hillsborough', 'Alachua', 'Leon',
                                                          'Duval', 'Broward', 'Pinellas'])
with open(os.path.join(OUT, 'fdacs_records.json'), 'w') as fh:
    json.dump(recs, fh, indent=0)
with open(os.path.join(OUT, 'summary.txt'), 'w') as fh:
    fh.write(f'{len(recs)} records\n')
    fh.write(json.dumps(dp._GROUP_STATUS, default=str)[:2000] + '\n')
    fh.write(json.dumps({k: str(v)[:500] for k, v in dp._FRESHNESS_HOLDS.items()})[:3000] + '\n')
print(len(recs))
