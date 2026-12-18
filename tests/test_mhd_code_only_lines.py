"""An MHD observation that cites a section and says nothing else ('5:
2-501.11', Dallas, 2026-12-18) ships with the item's title from the page's
compliance grid. Synthetic page, made-up place; no network."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

PAGE = """<html><body><h1>Sample Grill</h1>
<h5 class="observations-header">Observations &amp; Corrective Actions</h5>
<p class="observations-text">5: 2-501.11<br /><br />14: 3-203.12(B)<br /><br />
15: 3-302.11(A)(1)(a) RAW OYSTERS STORED OVER READY TO EAT FOOD<br /><br />
28: 7-102.11 &amp; 7-201.11(A)<br /><br />38: 6-501.111(C)<br /><br />
52: 19-126.5(c)<br /><br />60: 4-601.11(A)</p>
<div class="item"><span class="badge">OUT</span><p>5 Procedures for responding to vomiting &amp; diarrheal events</p></div>
<div class="item"><span class="badge">OUT</span><p>14 Required records available: shellstock tags, parasite destruction</p></div>
<div class="item"><span class="badge">OUT</span><p>15 Food separated and protected</p></div>
<div class="item"><span class="badge">OUT</span><p>28 Toxic substances properly identified, stored, used</p></div>
<div class="item"><span class="badge">OUT</span><p>38 Insects, rodents, &amp; animals not present</p></div>
<div class="item"><span class="badge">OUT</span><p>52 Sewage and waste water properly disposed</p></div>
<div class="item"><span class="badge">IN</span><p>60 Not marked out</p></div>
</body></html>"""


class CodeOnlyLineTests(unittest.TestCase):
    def test_a_code_only_line_takes_the_grid_title(self):
        obs = dp._mhd_parse_detail_html(PAGE)
        self.assertEqual(obs, [
            '5: 2-501.11 Procedures for responding to vomiting & diarrheal events',
            '14: 3-203.12(B) Required records available: shellstock tags, parasite destruction',
            '15: 3-302.11(A)(1)(a) RAW OYSTERS STORED OVER READY TO EAT FOOD',
            '28: 7-102.11 & 7-201.11(A) Toxic substances properly identified, stored, used',
            '38: Insects, rodents, and animals not present',
            '52: Wastewater properly disposed',
            '60: 4-601.11(A)',          # not OUT in the grid: as printed
        ])
        titled = [o for o in obs if isinstance(o, dp._MHDTitleLine)]
        self.assertEqual(len(titled), 5)
        self.assertNotIsInstance(obs[2], dp._MHDTitleLine)   # the inspector's words win

    def test_titles_never_force_an_f_and_the_pest_item_is_the_registered_one(self):
        obs = dp._mhd_parse_detail_html(PAGE)
        self.assertIsNone(dp._text_cap('|||'.join(o for o in obs if isinstance(o, dp._MHDTitleLine))))
        import jev_reader
        self.assertEqual(jev_reader.cited_pest_item(obs[4]), 'pests_unspecified')

    def test_the_section_stays_first_so_form_tiers_do_not_move(self):
        for before, after in (('5: 2-501.11', dp._mhd_parse_detail_html(PAGE)[0]),
                              ('14: 3-203.12(B)', dp._mhd_parse_detail_html(PAGE)[1])):
            self.assertEqual(dp._wv_form_tier(before), dp._wv_form_tier(after))

    def test_without_a_grid_the_line_ships_as_printed(self):
        page = PAGE.split('<div class="item">')[0] + '</body></html>'
        obs = dp._mhd_parse_detail_html(page)
        self.assertIn('5: 2-501.11', obs)
        self.assertFalse(any(isinstance(o, dp._MHDTitleLine) for o in obs))

    def test_citation_only(self):
        for rest in ('2-501.11', '3-203.12(B)', '228.31(b)', '19-126.5(c)',
                     '11-50-20(c)', '7-102.11 & 7-201.11(A)', '3717-1-02.4(A)(1)'):
            self.assertTrue(dp._mhd_citation_only(rest), rest)
        for rest in ('2-501.11 NO PLAN', 'COS', '', 'Observed no soap', '3-501.17 COS'):
            self.assertFalse(dp._mhd_citation_only(rest), rest)


if __name__ == '__main__':
    unittest.main()
