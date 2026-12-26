"""A '<' an inspector typed is text, not a tag (MyHealthDepartment detail
pages, 2026-12-25).

The portal prints inspectors' words unescaped. Austin's stock sentence for a
holding temperature reads "... of TCS foods, < 4 hours. Observed rice at 115
degrees F<br />Corrective Actions: ...", and the old tag pattern took
everything from that '<' to the next tag's '>' for one tag: the food and the
temperature never shipped. Places are made up."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402


def page(block, comments=None):
    extra = (f'<h5 class="comments-header">Additional Comments</h5><p class="comments-text">{comments}</p>'
             if comments is not None else '')
    return ('<html><body><h1>Sample Grill | 2017 FDA Food Inspection | Routine</h1>'
            '<h3 class="observations-header">Observations &amp; Corrective Actions</h3>'
            f'<p class="observations-text">{block}</p>{extra}</body></html>')


class UntagTests(unittest.TestCase):

    def test_a_less_than_sign_before_a_number_is_text(self):
        self.assertEqual(
            dp._mhd_untag('Observed improper hot hold of TCS foods, < 4 hours. Observed rice at 115 degrees F'
                          '<br />Corrective Actions: Rapidly re-heat.'),
            'Observed improper hot hold of TCS foods, < 4 hours. Observed rice at 115 degrees F '
            'Corrective Actions: Rapidly re-heat.')
        self.assertEqual(dp._mhd_untag('Cooler at <41F and soup >135F<br>ok'), 'Cooler at <41F and soup >135F ok')
        self.assertEqual(dp._mhd_untag('temp<5 and x<y>z'), 'temp<5 and x<y>z')

    def test_a_less_than_sign_before_a_word_is_text(self):
        # not an element's name, or another '<' before the '>'
        self.assertEqual(dp._mhd_untag('Milk <than 41F and >135F<br />ok'), 'Milk <than 41F and >135F ok')
        self.assertEqual(dp._mhd_untag('Soup <brought to 165F> served'), 'Soup <brought to 165F> served')

    def test_real_tags_comments_and_entities_still_go(self):
        self.assertEqual(
            dp._mhd_untag('a &lt; b &amp; c <o:p></o:p> <!-- hidden --> d<br>e<BR/>f <b>g</b> '
                          '<span class="x">h</span> <a href="/x?y=1">i</a>'),
            'a < b & c d e f g h i')
        self.assertEqual(dp._mhd_untag('<strong>Observed</strong>&nbsp;mold <em>inside</em> the ice machine'),
                         'Observed\xa0mold inside the ice machine'.replace('\xa0', ' '))

    def test_the_observation_keeps_what_follows_the_sign(self):
        lines = dp._mhd_parse_detail_html(page(
            '21: 3-501.16(A)(1)  Observed improper hot hold of TCS foods, < 4 hours. Observed rice at 115 '
            'degrees F<br />Corrective Actions: [CORRECTIVE ACTION] Rapidly re-heat to 165°F.\n<br /><br />'
            '22: 3-501.16(A)(2)  Observed improper cold hold of TCS foods, > 4 hours -- sour cream at 56F.'
            '<br />Corrective Actions: Food voluntarily discarded.'))
        self.assertEqual(lines, [
            '21: 3-501.16(A)(1) Observed improper hot hold of TCS foods, < 4 hours. Observed rice at 115 degrees F '
            'Corrective Actions: [CORRECTIVE ACTION] Rapidly re-heat to 165°F.',
            '22: 3-501.16(A)(2) Observed improper cold hold of TCS foods, > 4 hours -- sour cream at 56F. '
            'Corrective Actions: Food voluntarily discarded.'])

    def test_the_inline_script_template_keeps_it_too(self):
        html = ('<script>var itemNum = "20"; var comments = `Cold holding &lt;41F not met: salsa <b>at 52F</b>, '
                'held < 2 hours`;</script>')
        self.assertEqual(dp._mhd_parse_detail_html(html),
                         ['20: Cold holding <41F not met: salsa at 52F , held < 2 hours'])


class CommentsTests(unittest.TestCase):

    def test_the_comments_are_read_as_paragraphs(self):
        html = page('', 'CFM: Jane Placeholder<br /><br />Observed cut tomatoes at 50F, < 4 hours.<br />'
                        'Send proof to <a href="/cdn-cgi/l/email-protection" class="__cf_email__" '
                        'data-cfemail="94e4f5">[email&#160;protected]</a> or text (737) 555-0199.')
        self.assertEqual(dp._mhd_comment_paragraphs(html),
                         ['CFM: Jane Placeholder', 'Observed cut tomatoes at 50F, < 4 hours.',
                          'Send proof to [email] or text (737) 555-0199.'])
        self.assertEqual(dp._mhd_comment_paragraphs(page('16: dirty slicer')), [])

    def test_the_reopening_verdict_reads_the_same_block_as_before(self):
        self.assertTrue(dp._mhd_reopening_verdict(page('', 'Facility is approved to reopen.')))
        self.assertFalse(dp._mhd_reopening_verdict(page('', 'Facility may not reopen until approved.')))
        self.assertFalse(dp._mhd_reopening_verdict(page('16: dirty slicer')))

    def test_only_a_tenant_with_a_note_reader_ships_its_comments(self):
        noted = sorted(k for k, cfg in dp.MHD_METRO_JURISDICTIONS.items() if cfg.get('notes'))
        self.assertEqual(noted, ['aph'])
        self.assertFalse(any(cfg.get('notes') for cfg in dp.DFW_JURISDICTIONS.values()))
        for key in noted:
            self.assertIn(dp.MHD_METRO_JURISDICTIONS[key]['notes'], dp.MHD_NOTE_READERS)


if __name__ == '__main__':
    unittest.main()
