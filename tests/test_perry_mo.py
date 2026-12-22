"""Perry County MO: the Health Department's report PDFs (made-up places)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

URL = 'https://www.perrycountyhealth.com/cmsAdmin/uploads/3/routine-inspection-test-08-13-2026.pdf'

PAGE = '''<h3 class="post-title">Hilltop Diner &amp; Grill</h3>
<p>100 Main Street<br/>
 Perryville, MO 63775</p>
<ul class="list-checked black">
<li><a href="/cmsAdmin/uploads/3/./routine-inspection-hilltop-08-13-2026.pdf" target="_blank">Routine Inspection 08/13/2026</a></li>
<li><a href="/cmsAdmin/uploads/3/follow-up-hilltop-08-20-2026.pdf" target="_blank">Follow-up Inspection 08/20/2026</a></li>
<li><a href="/cmsAdmin/uploads/3/routine-hilltop-03-02-2025.pdf" target="_blank">Routine inspection 3.2.</a></li>
</ul>'''


def field(name, value='', page=1, rect=(0, 0, 0, 0), kind='Tx', on=False):
    return {'name': name, 'type': kind, 'value': value, 'on': on, 'rect': list(rect), 'page': page}


def form(purpose='routine', types=('restaurant',), prio='', prio_codes='', prio_marks='',
         core='', core_codes=''):
    fields = [field('date', '11/03/2026', page=0)]
    fields += [field(t, kind='Btn', on=True, page=0) for t in types]
    if purpose:
        fields.append(field(purpose, kind='Btn', on=True, page=0))
    fields += [
        field('Priority Items 1', prio, rect=(76, 369, 514, 600)),
        field('Code Reference 1', prio_codes, rect=(23, 369, 76, 600)),
        field('Correct By Date 1', prio_marks, rect=(513, 369, 559, 600)),
        field('Core Items 2', core, rect=(76, 119, 514, 343)),
        field('Code Reference 2', core_codes, rect=(23, 119, 76, 343)),
        # The comments box names people: never read.
        field('Comments 1', 'Spoke with the owner, see e-mail', page=2),
    ]
    return fields


class PerryPageTest(unittest.TestCase):
    def test_page(self):
        name, street, town, zip_code, reports = P._pry_page(PAGE)
        self.assertEqual(name, 'Hilltop Diner & Grill')
        self.assertEqual((street, town, zip_code), ('100 Main Street', 'Perryville', '63775'))
        self.assertEqual(len(reports), 3)
        self.assertEqual(reports[0][2], '2026-08-13')
        self.assertNotIn('/./', reports[0][0])
        # No year in the link text: the file name's date.
        self.assertEqual(reports[2][2], '2025-03-02')

    def test_place(self):
        self.assertEqual(P._pry_place('Hilltop LLC', '1 Main St', 'Mcbride', ''),
                         ('Hilltop', '1 Main St', 'McBride', '63776'))
        self.assertIsNone(P._pry_place('Truck', 'Mobile', 'Perryville', '63775'))
        self.assertIsNone(P._pry_place('Far Cafe', '1 Main St', 'Cape Girardeau', '63701'))


class PerryReportTest(unittest.TestCase):
    def read(self, fields):
        with mock.patch.object(P, '_pdf_form_fields', return_value=fields):
            return P._pry_report(b'%PDF')

    def test_scored(self):
        prio = ('Observed: Raw chicken stored above lettuce in the walk-in.\r'
                'Required: Raw animal foods shall be stored below.\r\r'
                'Observed: No sanitizer in the wiping cloth bucket.\rCorrected: on site.')
        core = ('Observed: Dust on the fan guard.\rRequired: Keep clean.\r\r'
                'Note: Hood cleaning is due next month.')
        rep = self.read(form(prio=prio, prio_codes='3-302.11(A)\r\r4-501.114',
                             prio_marks='11/10/2026\r\rCOS', core=core,
                             core_codes='6-501.12(A)'))
        rec, why = P._pry_record(('Hilltop Diner', '100 Main Street', 'Perryville', '63775'), URL, rep)
        self.assertIsNone(why)
        self.assertEqual(rec['inspection_date'], '2026-11-03')
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations']), (2, 0, 1))
        self.assertEqual(rec['risk_score'], 89)
        texts = [v[2] for v in rec['violations']]
        self.assertTrue(texts[0].startswith('3-302.11(A) Raw chicken'))
        self.assertTrue(texts[1].endswith('Corrected on site.'))
        self.assertFalse(any('shall' in t for t in texts))
        self.assertEqual(rec['violations'][-1][1], P.NOTE_TIER)
        self.assertFalse(any('e-mail' in t for t in texts))

    def test_nothing_found(self):
        rep = self.read(form(prio='No priority items found during inspection.',
                             core='No core items found during inspection.'))
        rec, _ = P._pry_record(('Hilltop Diner', '100 Main Street', 'Perryville', '63775'), URL, rep)
        self.assertEqual((rec['risk_score'], rec['violations']), (100, []))

    def test_not_routine_or_not_food(self):
        place = ('Hilltop Diner', '100 Main Street', 'Perryville', '63775')
        _, why = P._pry_record(place, URL, self.read(form(purpose='followup')))
        self.assertEqual(why, 'not a routine visit (form)')
        _, why = P._pry_record(place, URL, self.read(form(types=('c.store',))))
        self.assertEqual(why, 'not a restaurant (type)')
        rec, _ = P._pry_record(('Hilltop Elementary', '1 School St', 'Perryville', '63775'),
                               URL, self.read(form(types=('school',))))
        self.assertEqual(rec['facility_kind'], 'school')

    def test_scan(self):
        with self.assertRaises(ValueError):
            self.read([])


if __name__ == '__main__':
    unittest.main()
