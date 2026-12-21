"""Stone County MO: the monthly inspection PDFs (made-up places)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

URL = 'https://stonecountyhealthdepartment.com/wp-content/uploads/2026/11/November-2026-Inspections.pdf'


class StoneFilesTest(unittest.TestCase):
    def test_links_and_months(self):
        page = ('<a href="/wp-content/uploads/2026/11/November-2026-Inspections.pdf">Nov</a>'
                '<a href="https://stonecountyhealthdepartment.com/wp-content/uploads/2024/08/foodstoriesjul24.pdf">Jul</a>'
                '<a href="/wp-content/uploads/2026/01/flyer.pdf">flyer</a>')
        files = P._stn_files(page)
        months = sorted(m for _, m in files)
        self.assertEqual(months, ['2024-07-01', '2026-11-01'])


class StoneEntriesTest(unittest.TestCase):
    def _lines(self, left):
        return [
            [(left, 'LAKESIDE GRILL'), (left + 200, '100 Lake Road, Kimberling City, MO')],
            [(left, 'Routine'), (420, '11/3/2026')],
            [(left, 'Priority 2')],
            [(left + 24, '1.'), (left + 49, 'Raw eggs stored over salad.*')],
            [(left + 24, '2.'), (left + 49, 'No sanitizer in the')],
            [(left + 49, 'wiping cloth bucket.')],
            [(left, 'Core 3')],
            [(left, 'HILLTOP DINER'), (left + 200, '5 Main Street, Galena, MO')],
            [(left, 'Routine'), (420, '11/4/2026')],
            [(left, 'Priority 1')],
            [(left, 'Core 0')],
        ]

    def test_both_margins(self):
        for left in (36, 72):
            with mock.patch.object(P, '_stn_lines', return_value=self._lines(left)):
                entries = P._stn_entries(b'')
            self.assertEqual(len(entries), 2)
            first, second = entries
            self.assertEqual(first[0], 'LAKESIDE GRILL')
            self.assertEqual(first[3], '2026-11-03')
            self.assertEqual((first[4], first[5]), (2, 3))
            self.assertEqual(first[6][1], 'No sanitizer in the wiping cloth bucket.')
            self.assertIsNone(first[7])
            self.assertEqual(second[7], 'items do not number the priority count')


class StoneRecordTest(unittest.TestCase):
    def entry(self, name='LAKESIDE GRILL', address='100 Lake Road, Kimberling City, MO',
              vtype='Routine', prio=1, core=2, items=None):
        return (name, address, vtype, '2026-11-03', prio, core,
                items if items is not None else ['Raw eggs stored over salad.*'], None)

    def test_scored_record(self):
        rec, why = P._stn_record(self.entry(), URL)
        self.assertIsNone(why)
        self.assertEqual(rec['risk_score'], 93)
        self.assertEqual(rec['city'], 'Kimberling City')
        self.assertEqual(rec['zip'], '65686')
        self.assertTrue(rec['violations'][0][2].endswith('Corrected on site.'))
        self.assertEqual(rec['source'], P.STN_SOURCE)

    def test_left_out(self):
        self.assertIsNone(P._stn_record(self.entry(vtype='Follow-up'), URL)[0])
        self.assertIsNone(P._stn_record(self.entry(name='FUNNEL CAKES (SDC)'), URL)[0])
        self.assertIsNone(P._stn_record(self.entry(address='Fall Festival, Galena, MO'), URL)[0])
        self.assertIsNone(P._stn_record(self.entry(address='9 Elm Street, Clever, MO'), URL)[0])
        self.assertIsNone(P._stn_record(self.entry(name='DOLLAR GENERAL #1'), URL)[0])

    def test_school_tagged(self):
        rec, _ = P._stn_record(self.entry(name='GALENA ELEMENTARY SCHOOL', items=[], prio=0, core=0), URL)
        self.assertEqual(rec['facility_kind'], 'school')
        self.assertEqual(rec['risk_score'], 100)


if __name__ == '__main__':
    unittest.main()
