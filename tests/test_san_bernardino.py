"""San Bernardino County CA: list parsing, inspection filtering (no network)."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as p  # noqa: E402

ROW = ("<div class='row' onclick='ViewFacInfo(\"{fid}\");'> <div class='col-md-3'><span class='boldText "
       "hidden-md hidden-lg'>Facility: &nbsp;</span>{name}</div><div class='col-md-3'><span class='boldText "
       "hidden-md hidden-lg'>Address: &nbsp;</span>3724 PHELAN</div><div class='col-md-2'><span "
       "class='boldText hidden-md hidden-lg'>City: &nbsp;</span>PHELAN</div><div class='col-md-3'><div "
       "style='padding: 0;' class='col-md-7'><span class='boldText hidden-md hidden-lg'>Inspection: "
       "&nbsp;</span>{date}</div></div></div>")

SUMMARY = {
    'RecordID': 'PR0002874|PR0002874|PR0002874|PR0002874|PR0002874|PR0009999',
    'Service': ('003 Inspection - Follow Up Inspection|001 Inspection - Routine|'
                '033 Re-score Grade Inspection|004 Complaint - Initial|001 Inspection - Routine|'
                '001 Inspection - Routine'),
    'InspectionDate': '12/02/2026|11/30/2026|11/20/2026|11/15/2026|01/16/2025|11/25/2026',
    'Score': '2 violations|84.00|93.00||91.00|99.00',
    'FacilityName': 'EL PATRON FAMILY RESTAURANT', 'Address': '3724  PHELAN RD  A',
    'City': 'PHELAN', 'Zip': '92372',
    'AllPE': 'PR0002874|PR0009999', 'AllPEDesc': 'Public Eating Pl (0-24 Seats)|Prepackaged Food Mkt',
}


class SanBernardinoTest(unittest.TestCase):
    def test_list_page(self):
        html = ROW.format(fid='FA0000288', name='EL PATRON &amp; SONS', date='12/2/2026') \
            + ROW.format(fid='FA0000580', name='TACOS', date='11/30/2026')
        with mock.patch.object(p, '_sb_post', return_value=html + '|1|9628|inspection desc|'):
            rows, total = p._sb_list_page(1)
        self.assertEqual(total, 9628)
        self.assertEqual(rows[0], ('FA0000288', 'EL PATRON & SONS', '2026-12-02'))
        self.assertEqual(rows[1][2], '2026-11-30')

    def test_list_page_layout_change_raises(self):
        html = "<div onclick='ViewFacInfo(\"FA1\");'>something else</div>"
        with mock.patch.object(p, '_sb_post', return_value=html + '|1|9628|x|'):
            with self.assertRaises(p._SbError):
                p._sb_list_page(1)

    def test_facility_ships_routine_and_rescore_of_eating_permits(self):
        with mock.patch.object(p, '_sb_post', return_value=SUMMARY) as post:
            recs, why = p._sb_facility('FA0000288', '2026-11-01')
        self.assertEqual(why, '')
        self.assertEqual(post.call_count, 1)
        # the market permit's 99 is not shipped
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in recs],
                         [('2026-11-30', 84), ('2026-11-20', 93)])
        r = recs[0]
        self.assertEqual((r['address'], r['city'], r['zip'], r['state']),
                         ('3724 Phelan Rd A', 'Phelan', '92372', 'CA'))
        self.assertEqual(r['source'], p.SB_SOURCE)
        self.assertEqual(r['source_id'], 'sbc_PR0002874_2026-11-30')
        self.assertEqual(r['violations'], [])

    def test_facility_without_eating_permit(self):
        s = dict(SUMMARY, AllPE='PR1', AllPEDesc='Micromarket')
        with mock.patch.object(p, '_sb_post', return_value=s):
            recs, why = p._sb_facility('FA1', '2026-11-01')
        self.assertEqual((recs, why), ([], 'no eating-place permit'))

    def test_school_by_name(self):
        # A school kitchen ships since 2026-12-09, tagged; a jail's stays out.
        s = dict(SUMMARY, FacilityName='LINCOLN ELEMENTARY SCHOOL')
        with mock.patch.object(p, '_sb_post', return_value=s):
            recs, why = p._sb_facility('FA1', '2026-11-01')
        self.assertEqual({p.record_facility_kind(r) for r in recs}, {'school'})
        s = dict(SUMMARY, FacilityName='WEST VALLEY DETENTION CENTER')
        with mock.patch.object(p, '_sb_post', return_value=s):
            recs, why = p._sb_facility('FA1', '2026-11-01')
        self.assertEqual(why, 'institution by name')

    def test_school_permit(self):
        # A school's kitchen permit ships tagged since 2026-12-24, whatever
        # the name says; a prepackaged-only school permit does not.
        s = dict(SUMMARY, FacilityName='CREEK VIEW', AllPEDesc='School Limited Food Preparation')
        with mock.patch.object(p, '_sb_post', return_value=s):
            recs, why = p._sb_facility('FA1', '2026-11-01')
        self.assertTrue(recs)
        self.assertEqual({r['facility_kind'] for r in recs}, {'school'})
        s = dict(SUMMARY, FacilityName='CREEK VIEW', AllPEDesc='School Prepackaged Food')
        with mock.patch.object(p, '_sb_post', return_value=s):
            recs, why = p._sb_facility('FA1', '2026-11-01')
        self.assertEqual((recs, why), ([], 'no eating-place permit'))

    def test_escaped_apostrophe_and_type(self):
        s = dict(SUMMARY, FacilityName="DALIA\\'S PIZZA")
        with mock.patch.object(p, '_sb_post', return_value=s):
            recs, _ = p._sb_facility('FA1', '2026-11-01')
        self.assertEqual(recs[0]['name'], "Dalia's Pizza")
        self.assertEqual([r['inspection_type'] for r in recs], ['Routine', 'Re-score Grade Inspection'])

    def test_registered(self):
        import jev_reader
        self.assertIn(p.SB_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertNotIn(p.SB_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            wf = f.read()
        self.assertIn('sanbernardino', wf)


if __name__ == '__main__':
    unittest.main()
