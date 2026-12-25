"""Temporary-event booths on the DFW portal tenants (2026-12-25). Plano files
each event vendor's booth inspection as permitType 'Temporary Event', purpose
'Temporary Event', with a name ending '(Temp)' and the vendor's home address,
and those shipped as restaurants all over Texas and beyond. They are left out
of every DFW tenant now, as every other source leaves event booths out.
Places are made up."""
import os
import sqlite3
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))
import dfw_event_booths as booths  # noqa: E402


def _row(name, permit_type='Food Establishment Type III with Grease Trap', purpose='Routine', **kw):
    row = {'inspectionID': 'A1B2C3D4-0000-0000-0000-00000000000B', 'establishmentName': name,
           'addressLine1': '100 Sample St', 'city': 'Plano', 'state': 'TX', 'zip': '75074',
           'inspectionDate': '2026-12-19T00:00:00.000Z', 'purpose': purpose,
           'programName': 'Food + Liquid Waste', 'permitType': permit_type,
           'inspectionType': 'Retail Food Establishment 2025', 'score': 100}
    row.update(kw)
    return row


def _why(row, slug='plano'):
    cfg = dp.DFW_JURISDICTIONS[slug]
    return dp._mhd_row_rejection(row, exclude=dp._mhd_exclude_patterns(cfg))


class EventBoothTests(unittest.TestCase):

    def test_every_dfw_tenant_carries_the_rule(self):
        # a tenant may add patterns of its own ({**DFW_EVENT_EXCLUDE, ...}), never drop these
        for slug, cfg in dp.DFW_JURISDICTIONS.items():
            for field, rx in dp.DFW_EVENT_EXCLUDE.items():
                self.assertEqual((cfg.get('exclude') or {}).get(field), rx, f'{slug} {field}')

    def test_a_temporary_event_booth_ships_nothing(self):
        # the shape every one of Plano's booths had in the 2024-2026 search
        self.assertEqual(_why(_row('Sample Kabab Co. Llc (Temp)', 'Temporary Event',
                                   'Temporary Event', programName='Food')), 'excluded')
        self.assertEqual(_why(_row('Sample Crepes (Temp)', 'Temporary Event - Additional Booth',
                                   'Temporary Event')), 'excluded')

    def test_any_one_of_the_three_marks_is_enough(self):
        # a booth typed under another permit, or followed up
        self.assertEqual(_why(_row('Sample Grill (Temp)', 'Food Establishment Type III',
                                   'Temporary Event')), 'excluded')
        self.assertEqual(_why(_row('Sample Truck (Temp)', 'MFU Type III', 'Routine')), 'excluded')
        self.assertEqual(_why(_row('Sample Sweets', 'Temporary Event', 'Follow-Up')), 'excluded')
        self.assertEqual(_why(_row('Sample Bowls', purpose='Temporary Event')), 'excluded')
        self.assertEqual(_why(_row('Sample Tacos (TEMP)')), 'excluded')

    def test_restaurants_and_school_kitchens_still_ship(self):
        for name in ('Sample Grill', 'Temple Sample Bar', 'Tempura Sample House', 'Sample Tempo Cafe',
                     'Sample Bistro (Plano)'):
            self.assertEqual(_why(_row(name)), '', name)
        self.assertEqual(_why(_row('Sample Elementary School', 'School/Exempt (Food + LW)')), '')
        self.assertEqual(_why(_row('Sample Grill', purpose='Follow-Up')), '')

    def test_the_other_tenants_read_the_same_way(self):
        for slug in ('dallas', 'fort-worth-texas', 'frisco', 'tarrant'):
            self.assertEqual(_why(_row('Sample Grill', 'Restaurant'), slug), '', slug)
            self.assertEqual(_why(_row('Sample Booth', 'Temporary Food Event'), slug), 'excluded', slug)


class CleanupTests(unittest.TestCase):

    def _db(self):
        db = sqlite3.connect(':memory:')
        db.executescript("""
            CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT, source TEXT);
            CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT);
            CREATE TABLE inspection_followups (id TEXT PRIMARY KEY, restaurant_id TEXT);
            CREATE TABLE recent_lows (inspection_id TEXT PRIMARY KEY, restaurant_id TEXT);
            INSERT INTO restaurants VALUES ('b1', 'Sample Crepes (Temp)', 'Plano Health Dept'),
                                           ('b2', 'Sample Bowls (Temp)', 'Plano Health Dept'),
                                           ('r1', 'Sample Grill', 'Plano Health Dept'),
                                           ('r2', 'Renamed Sample Cafe', 'Plano Health Dept');
            INSERT INTO inspections VALUES ('i1', 'b1'), ('i2', 'b1'), ('i3', 'r1'), ('i4', 'r2'), ('i5', 'b2');
            INSERT INTO inspection_followups VALUES ('f1', 'b1'), ('f2', 'r1');
            INSERT INTO recent_lows VALUES ('i2', 'b1'), ('i3', 'r1');
        """)
        return db

    def test_only_booths_go_and_a_second_load_changes_nothing(self):
        rows = [{'id': 'b1', 'name': 'Sample Crepes (Temp)', 'source': 'Plano Health Dept'},
                {'id': 'b2', 'name': 'Sample Bowls (Temp)', 'source': 'Dallas Health Dept'},
                {'id': 'r1', 'name': 'Sample Grill', 'source': 'Plano Health Dept'},
                # exported as a booth, renamed since: the SQL guard keeps it
                {'id': 'r2', 'name': 'Old Sample Cafe (Temp)', 'source': 'Plano Health Dept'}]
        places = booths.booths(rows)
        self.assertEqual([r['id'] for r in places], ['b1', 'r2'])
        sql = booths.seed_sql(places)
        db = self._db()
        db.executescript(sql)
        db.executescript(sql)
        self.assertEqual(sorted(r[0] for r in db.execute('SELECT id FROM restaurants')), ['b2', 'r1', 'r2'])
        self.assertEqual(sorted(r[0] for r in db.execute('SELECT id FROM inspections')), ['i3', 'i4', 'i5'])
        self.assertEqual([r[0] for r in db.execute('SELECT id FROM inspection_followups')], ['f2'])
        self.assertEqual([r[0] for r in db.execute('SELECT inspection_id FROM recent_lows')], ['i3'])

    def test_the_embedded_records_go_too(self):
        content = ('/* header */\nwindow.DATA = [{"n":"Sample Crepes (Temp)","i":"b1"},'
                   '{"n":"Sample Grill","i":"r1"}];\n')
        new, removed = booths.clean_data_js(content, [{'id': 'b1'}])
        self.assertEqual(removed, 1)
        self.assertEqual(new, '/* header */\nwindow.DATA = [{"n":"Sample Grill","i":"r1"}];\n')


if __name__ == '__main__':
    unittest.main()
