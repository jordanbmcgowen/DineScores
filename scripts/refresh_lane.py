#!/usr/bin/env python3
"""Checks that a refresh run may take a parallel backfill lane.

refresh-data.yml runs in the `data-refresh` concurrency group, one job at a
time, with the Orange County poll, the map pins jobs and the relay source QA
runs. A history backfill may instead take lane a, b, c, d or e (the `lane`
input, group `data-refresh-lane-<x>`), each of which runs one job at a time
beside the shared lane. So at most six refresh runs write at once (d and e
since 2026-12-24: b and c held a day of one thread's slices while another
had a day of history chunks to run).

A lane must never read a source whose limits are shared between runs:

- the MyHealthDepartment portal (DFW, the metro tenants, Ohio, West
  Virginia, Tennessee, Hawaii ...: about 250 searches a connection and a
  detail-page ban window a few hundred pages wide),
- Las Vegas (SNHD throttles and then blocks),
- Orange County CA (the MHD tenant the daily poll reads).

Those stay in the shared lane, where only one run reads them at a time.
Two lanes must not read the same source either (each would hold the
other's window and double the site's load); that is the dispatcher's rule,
since a lane cannot see what the others are running.

Usage: refresh_lane.py LANE UNTIL_DATE CITY [CITY ...]
Exits 1 and prints the reason when LANE may not take the run; an empty LANE
is the shared lane and always passes.
"""
import os
import sys

LANES = ('a', 'b', 'c', 'd', 'e')

# Run names of the workflow's own lists: the scheduled lists read the
# shared portals.
LIST_NAMES = ('', 'midweek', 'thursday')

# Sources outside the MHD tables that share a limit between runs.
SHARED_SLUGS = {
    'vegas': 'Las Vegas (SNHD rate limit)',
    'lasvegas': 'Las Vegas (SNHD rate limit)',
    'orangecounty': 'Orange County CA (MyHealthDepartment)',
    'anaheim': 'Orange County CA (MyHealthDepartment)',
    'orangecountysweep': 'Orange County CA (MyHealthDepartment)',
    'dfw': 'DFW (MyHealthDepartment)',
}


def shared_reason(city, pipeline):
    """Why CITY reads a shared portal, or None."""
    if city in SHARED_SLUGS:
        return SHARED_SLUGS[city]
    if city in getattr(pipeline, 'DFW_JURISDICTIONS', {}):
        return 'DFW (MyHealthDepartment)'
    if pipeline._mhd_metro_keys([city]):
        return 'the MyHealthDepartment portal'
    return None


def check(lane, until_date, cities, pipeline):
    """A list of reasons the run may not take LANE (empty when it may)."""
    lane = (lane or '').strip()
    if not lane:
        return []
    if lane not in LANES:
        return [f"lane is one of {', '.join(LANES)} (or empty for the shared lane), not {lane!r}"]
    problems = []
    if not (until_date or '').strip():
        problems.append('a lane is for history backfills: set until_date too')
    names = [c for c in cities if c]
    if not names or any(c in LIST_NAMES[1:] for c in names):
        problems.append("a lane cannot run the scheduled lists; name the sources in 'cities'")
    for city in names:
        reason = shared_reason(city, pipeline)
        if reason:
            problems.append(f'{city} reads {reason}, whose limits are shared between runs: '
                            'run it in the shared lane (leave lane empty)')
    return problems


def main(argv):
    if len(argv) < 3:
        sys.stderr.write(__doc__)
        return 2
    lane, until_date, cities = argv[1], argv[2], argv[3:]
    if not lane.strip():
        return 0
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
    import dinescores_pipeline as pipeline  # noqa: E402 (only when a lane is asked for)
    problems = check(lane, until_date, cities, pipeline)
    for p in problems:
        print(f'::error::{p}')
    if not problems:
        print(f'Lane {lane}: runs beside the shared refresh lane.')
    return 1 if problems else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
