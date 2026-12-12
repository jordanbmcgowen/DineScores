"""Tests for the Gillespie County Health Division (Fredericksburg, TX)
fetcher. No network: the site's pages are fixtures under
tests/fixtures/gillespie/ (the place list cut to 13 rows, one place page and
nine inspection summaries, saved 2026-12-12). People's names in them (the
inspector, the person who received the report, the owner and the certificate
holders the inspectors write under items 21 and 22) and phone numbers were
replaced before saving."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
FIX = os.path.join(HERE, 'fixtures', 'gillespie')


def _read(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as fh:
        return fh.read()


def _record(sid):
    rep, why = dp._fbg_report(_read(f'summary_{sid}.html'))
    assert rep, why
    return rep, dp._fbg_record(rep, rep['name'], sid)


def _lines(rec):
    return [v[2] for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY]


def _notes(rec):
    return [v[2] for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]


class ReportTest(unittest.TestCase):
    def test_clean_visit(self):
        rep, (rec, why) = _record('7333')
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['city'], rec['zip'], rec['inspection_date']),
                         ('Fredericksburg Winery', 'Fredericksburg', '78624', '2026-10-19'))
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['total_violations']), (100, 100, 0))
        self.assertEqual(rec['source_url'], 'https://hia.cityoffbg.com/inspection/summary/7333/')
        self.assertEqual(rec['source_id'], 'gillespie_7333')

    def test_cited_items_take_their_form_weight(self):
        rep, (rec, _) = _record('7355')
        self.assertEqual(rep['score'], 80)
        self.assertEqual(rec['risk_score'], 80)
        tiers = {int(v[2].split(':')[0]): v[1] for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY}
        self.assertEqual(tiers[19], 'priority')               # 3 points
        self.assertEqual(tiers[31], 'priority_foundation')    # 2 points
        self.assertEqual(tiers[42], 'core')                   # 1 point
        self.assertIn('38: Observed improper defrosting. Corrected on site.', _lines(rec))
        self.assertEqual(rec['total_violations'], 11)

    def test_demerits_under_an_item_left_in_count(self):
        rep, (rec, _) = _record('7124')
        self.assertEqual(rep['score'], 88)
        self.assertTrue(rep['items'][32]['out'])
        self.assertTrue(any(line.startswith('32: Observed ice scoop') for line in _lines(rec)))

    def test_a_bar_closed_for_no_hot_water_is_an_f(self):
        rep, (rec, _) = _record('6511')
        self.assertEqual((rec['original_score'], rec['risk_score']), (94, dp.VERDICT_FAIL_RISK_CAP))
        self.assertEqual(rec['results'], 'Closed by the inspector')

    def test_a_cfm_suspension_is_not_a_closure(self):
        _rep, (rec, _) = _record('6938')
        self.assertEqual((rec['risk_score'], rec['results']), (93, ''))

    def test_unscored_and_other_visits_ship_nothing(self):
        rep, (rec, why) = _record('6389')
        self.assertTrue(rep['unscored'])
        self.assertIsNone(rec)
        self.assertIn('not scored', why)
        rep, (rec, why) = _record('7353')
        self.assertIsNone(rep['items'])
        self.assertIsNone(rec)
        self.assertEqual(why, 'purpose request of inspection')

    def test_pests_reach_the_text_rule(self):
        _rep, (rec, _) = _record('7149')
        pest = [line for line in _lines(rec) if line.startswith('34:')]
        self.assertEqual(pest, ['34: Observed (roaches & black beetles) in food preparation or food storage areas.'])

    def test_certificate_holders_never_ship(self):
        for sid in ('5951', '6938', '6511', '7124', '7355', '7149', '7333'):
            _rep, (rec, _) = _record(sid)
            for _cat, _tier, text in rec['violations']:
                self.assertNotRegex(text, r'Sample|name removed', (sid, text))
                if re.match(r'2[12]:', text):
                    self.assertNotRegex(text, r'\d{1,2}/\d{1,2}/\d{2}', (sid, text))
        _rep, (rec, _) = _record('5951')
        self.assertIn('21: Observed no documentation of a food manager in establishment.', _lines(rec))
        _rep, (rec, _) = _record('6938')
        self.assertTrue(any(line.startswith('21: Observed no cfm on site.') for line in _lines(rec)))

    def test_notes_leave_out_counts_readings_and_praise(self):
        for sid in ('5951', '6511', '6938', '7124', '7149', '7333', '7355'):
            _rep, (rec, _) = _record(sid)
            for note in _notes(rec):
                self.assertNotRegex(note, r'(?i)employees|grease trap|good work|great work', (sid, note))
                if dp.FBG_READING_RE.search(note):
                    self.assertRegex(note, dp.FBG_FINDING_WORD_RE, (sid, note))
        _rep, (rec, _) = _record('7149')
        self.assertIn('33: Observed chaulking in disrepair, replace by 12/2026.', _notes(rec))

    def test_a_layout_change_is_unread(self):
        page = _read('summary_7333.html')
        self.assertIsNone(dp._fbg_report(re.sub(r'<th>\s*Total:\s*</th>', '<th>Sum</th>', page))[0])
        # one item row lost: 46 of 47 items
        cut = re.sub(r'<tr id="\d+">\s*<td>47\..*?</tr>', '', page, count=1, flags=re.S)
        rep, why = dp._fbg_report(cut)
        self.assertIsNone(rep)
        self.assertIn('46 form items', why)


class HelperTest(unittest.TestCase):
    def test_street_and_town(self):
        st = dp._fbg_street_town
        self.assertEqual(st('1409 Lower Crabapple Rd 78624'), ('1409 Lower Crabapple Rd', 'Fredericksburg', '78624'))
        self.assertEqual(st('100 Main St 78671')[1:], ('Stonewall', '78671'))
        self.assertEqual(st('22979 W US Highway 290: Harper None'), ('22979 W US Highway 290', 'Harper', ''))
        self.assertEqual(st('500 S Main St 78028'), None)
        self.assertEqual(st('711 S. Eagle')[1:], ('Fredericksburg', ''))

    def test_long_day(self):
        self.assertEqual(dp._fbg_long_day('Sept. 28, 2026'), '2026-09-28')
        self.assertEqual(dp._fbg_long_day('March 12, 2026'), '2026-03-12')
        self.assertEqual(dp._fbg_long_day('None'), '')

    def test_names(self):
        ships = lambda n: dp._fbg_ships(dp._fbg_name(n))[0]  # noqa: E731
        self.assertFalse(ships('Revel TX LLC MFU'))
        self.assertFalse(ships('2024 Temporary Event Permit Inspection'))
        self.assertFalse(ships('Hill Country Catering'))
        self.assertTrue(ships('Revel Kitchen and Catering'))
        self.assertFalse(ships('Holiday Inn Express'))
        self.assertTrue(ships('Albert Hotel'))
        self.assertFalse(ships('Bethany Lutheran Church'))
        self.assertFalse(ships('Gillespie County Jail'))

    def test_notes(self):
        note = dp._fbg_note
        self.assertEqual(note(0, 'Employees- 15\nHill country pump service- 5/6/25'), '')
        self.assertEqual(note(0, 'Grease trap-July 24, 2025. Continue the great work.'), '')
        self.assertEqual(note(33, '200ppm mechanical'), '')
        self.assertEqual(note(33, 'Sanitizer 0ppm, not at proper concentration.'),
                         'Sanitizer 0ppm, not at proper concentration.')
        self.assertEqual(note(0, 'Grease trap overflowing behind the kitchen.'),
                         'Grease trap overflowing behind the kitchen.')
        self.assertEqual(note(21, 'Kayla 12/27/29'), '')
        self.assertEqual(note(0, 'Kayla 12/27/29'), '')


class _Resp:
    def __init__(self, text, status=200):
        self.content = text.encode('utf-8')
        self.status_code = status


def _place_page(*links):
    rows = ''.join(f'<li><a href="/inspection/summary/{sid}/">{label}</a></li>' for sid, label in links)
    return f'<html><body><ul>{rows}</ul></body></html>'


class FetchTest(unittest.TestCase):
    """The list, place pages and summaries, end to end."""

    def setUp(self):
        broken = re.sub(r'<th>\s*Total:\s*</th>', '<th>Sum</th>', _read('summary_7333.html'))
        broken = broken.replace('10/19/26', '12/2/26')
        self.pages = {
            '/place/public/': _read('list.html'),
            '/place/public/108/': _place_page(('7333', 'Oct. 19, 2026')),
            '/place/public/209/': _place_page(('7353', 'Oct. 28, 2026')),
            '/place/public/529/': _place_page(('7149', 'July 2, 2026'), ('9999', 'Dec. 2, 2026')),
            '/place/public/550/': _read('place_550.html'),
            '/inspection/summary/7333/': _read('summary_7333.html'),
            '/inspection/summary/7353/': _read('summary_7353.html'),
            '/inspection/summary/9999/': broken,
        }
        self.asked = []

    def _get(self, url, timeout=None):
        path = url[len(dp.FBG_BASE):]
        self.asked.append(path)
        page = self.pages.get(path)
        return _Resp(page) if page is not None else _Resp('not found', 404)

    def test_fetch(self):
        with mock.patch.object(dp.requests.Session, 'get', side_effect=self._get), \
                mock.patch.multiple(dp, FBG_DELAY=0, FBG_MIN_PLACES=5), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, '_past_deadline', return_value=False), \
                mock.patch.object(dp, '_hold_freshness') as hold, \
                mock.patch.object(dp, '_hold_window_start') as hold_start, \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_note_source_lag'):
            recs = dp.fetch_gillespie(since_date='2026-10-01', until_date='2026-12-31')
        self.assertEqual([r['source_id'] for r in recs], ['gillespie_7333'])
        # excluded places and places not inspected in the window are never opened
        for pid in ('785', '291', '341', '188', '678', '816', '761', '50', '815'):
            self.assertNotIn(f'/place/public/{pid}/', self.asked)
        # a summary outside the window is never downloaded
        self.assertNotIn('/inspection/summary/7149/', self.asked)
        # Swallows Eve's newest report did not download: held on its own
        hold.assert_called_once()
        self.assertEqual(hold.call_args[0][:2], (dp.FBG_SOURCE, '2026-11-12'))
        self.assertEqual(hold.call_args[1]['key'], 'insp:7379')
        hold_start.assert_not_called()
        # the broken report is logged, not held, and two unread are not a red run
        status.assert_not_called()

    def test_a_short_list_raises(self):
        with mock.patch.object(dp.requests.Session, 'get', side_effect=self._get), \
                mock.patch.multiple(dp, FBG_DELAY=0), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                dp.fetch_gillespie(since_date='2026-10-01')

    def test_an_unread_place_page_holds_and_is_red(self):
        del self.pages['/place/public/108/']
        with mock.patch.object(dp.requests.Session, 'get', side_effect=self._get), \
                mock.patch.multiple(dp, FBG_DELAY=0, FBG_MIN_PLACES=5), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, '_past_deadline', return_value=False), \
                mock.patch.object(dp, '_hold_freshness'), \
                mock.patch.object(dp, '_hold_window_start') as hold_start, \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_note_source_lag'):
            dp.fetch_gillespie(since_date='2026-10-01', until_date='2026-12-31')
        self.assertEqual(hold_start.call_args[1]['key'], 'place:108')
        self.assertEqual(status.call_args[0][:2], (dp.FBG_GROUP, 'error'))


if __name__ == '__main__':
    unittest.main()
