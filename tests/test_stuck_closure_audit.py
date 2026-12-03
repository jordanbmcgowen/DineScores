"""The stuck-closure audit's query and report (no network)."""
import os
import sqlite3
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'scripts'))
import stuck_closure_audit as audit  # noqa: E402


class StuckClosureAuditTests(unittest.TestCase):
    def test_query_finds_old_fails_not_out_of_business_or_clean_closures(self):
        db = sqlite3.connect(':memory:')
        db.executescript("""
            CREATE TABLE restaurants (id TEXT, source TEXT, inspection_date TEXT, vetted_grade TEXT);
            CREATE TABLE inspections (restaurant_id TEXT, inspection_date TEXT, source_id TEXT, results TEXT);
        """)
        rows = [('a', 'Chicago Open Data', '2026-10-01', 'F', '1', 'Fail'),
                ('b', 'NYC Open Data', '2026-10-01', 'F', 'x', 'Establishment Closed by DOHMH.'),
                ('c', 'Cincinnati Open Data', '2026-10-01', 'A', 'y', 'CLOS-NO  - No Violations Found'),
                ('d', 'Cincinnati Open Data', '2026-10-01', 'F', 'z', 'Closed - Out of Business'),
                ('e', 'Chicago Open Data', '2026-11-30', 'F', '2', 'Fail'),
                ('f', 'Boston Open Data', '2026-10-01', 'A', 'bos_1_2026-10-01', 'HE_Pass')]
        for rid, src, day, grade, sid, res in rows:
            db.execute('INSERT INTO restaurants VALUES (?,?,?,?)', (rid, src, day, grade))
            db.execute('INSERT INTO inspections VALUES (?,?,?,?)', (rid, day, sid, res))
        found = {r[0] for r in db.execute(audit.STUCK_SQL, ['2026-11-18'])}
        self.assertEqual(found, {'a', 'b'})

    def test_report(self):
        text = audit.render('2026-11-18', [('Boston Open Data', 173, 17, 128), ('Waco', 3, 3, None)])
        self.assertIn('| Boston Open Data | 173 | 17 | 128 |', text)
        self.assertIn('| Waco | 3 | 3 | not checked |', text)


if __name__ == '__main__':
    unittest.main()
