"""InstantInspector (Little Elm, Sachse, Pilot Point, Justin, Fannin County
TX): the vendor's public report pages. Pages are built here in the site's
markup; places and words are made up. No network."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader as jr  # noqa: E402

TITLES = {n: f'{n}. {dp.ACR_TX47_TITLES[n]}' for n in range(1, 48)}
TITLES[34] = '34. No evidence of Insect contamination, rodent/other animals.'
TITLES[20] = '20. Approved Sewage/Wastewater Disposal System, proper disposal.'


def _points(n):
    return 3 if n <= 20 else 2 if n <= 33 else 1


def _item(n, status, words=''):
    cls = {'IN': ' text-success', 'OUT': ' text-danger'}.get(status, '')
    icon = {'IN': 'fa-check', 'OUT': 'fa-times'}.get(status, 'fa-slash')
    return (f'<div class="row">\n <div class="col-md-2">\n  <h5 class="mb-0{cls}">\n'
            f'   <span class="fa fa-fw {icon}"></span> {status}\n  </h5>\n </div>\n'
            f' <div class="col-md-10">\n  <h5 class="mb-0">{TITLES[n]}</h5>\n </div>\n</div>\n'
            f'<div class="row mb-3">\n <div class="col-md-10 offset-md-2{cls}">\n  {words}\n </div>\n</div>')


def report(name='Sample Taco House', out=None, other=None, score=None, street='500 W Sample Pkwy',
           town='Little Elm, TX 75068', day='12/07/2026 10:02 am', kind='Routine', drop=()):
    """A report page: `out` {item: words} marked OUT, `other` {item: (status, words)}."""
    out, other = out or {}, other or {}
    total = sum(_points(n) for n in out)
    score = 100 - total if score is None else score
    parts = [f'<html><body><h1>Public Inspection Report</h1>'
             f'<h5 class="card-title mb-3">{name}</h5><small class="text-muted">Score</small>'
             f'<h1 class="text-success">{score}</h1>'
             f'<h5 class="h6 card-title">Address</h5><ul class="list-unstyled mb-0"><li class="mb-1">{street}</li>'
             f'<li class="mb-1">{town}</li></ul>'
             f'<h5 class="h6 card-title">Permit Number</h5><ul class="list-unstyled mb-0"><li class="mb-1">0</li></ul>'
             f'<h5 class="h6 card-title">Date of Inspection</h5><ul class="list-unstyled mb-0">'
             f'<li class="mb-1">{day}</li></ul>'
             f'<h5 class="h6 card-title">Inspection Type</h5><ul class="list-unstyled mb-0">'
             f'<li class="mb-1">{kind}</li></ul>']
    for first, last, label, pts in ((1, 20, 'Priority Items', '3 points each'),
                                    (21, 33, 'Priority Foundation Items', '2 points each'),
                                    (34, 47, 'Core Items', '1 point each')):
        parts.append(f'<div class="card-header text-center"><h4 class="mb-0">{label}</h4>'
                     f'<small class="text-muted">{pts}</small></div>')
        for n in range(first, last + 1):
            if n in drop:
                continue
            if n in out:
                parts.append(_item(n, 'OUT', out[n]))
            elif n in other:
                parts.append(_item(n, *other[n]))
            else:
                parts.append(_item(n, 'IN'))
    return '\n'.join(parts) + '</body></html>'


def directory(rows):
    body = ''.join(f'<tr>\n<td>{n}</td>\n<td>{a}</td>\n<td>{s}</td>\n'
                   f'<td><a href="pir.php?a=1&amp;b={b}&amp;detail=1">View report</a></td>\n</tr>'
                   for b, n, a, s in rows)
    return ('<html><body><h1>Public Inspection Reports</h1><table><tr><th>Location</th><th>Address</th>'
            f'<th>Score</th><th></th></tr>{body}</table></body></html>')


CLIENT = dp.INSI_CLIENTS['littleelm']


class ReportTests(unittest.TestCase):

    def test_a_report_reads_when_its_items_add_up_to_its_score(self):
        page = report(out={2: 'Observed TCS foods held above 41F;', 21: 'No CFM on site.', 45: 'Floors need cleaning.'},
                      other={10: ('IN', '200 ppm QAC'), 1: ('NA', ''), 5: ('NO', 'Not observed')})
        rep, why = dp._insi_report(page)
        self.assertEqual(why, '')
        self.assertEqual((rep['name'], rep['score'], rep['day'], rep['type']),
                         ('Sample Taco House', 94, '2026-12-07', 'Routine'))
        self.assertEqual((rep['street'], rep['town_line']), ('500 W Sample Pkwy', 'Little Elm, TX 75068'))
        self.assertEqual(sorted(n for n, it in rep['items'].items() if it['out']), [2, 21, 45])
        self.assertEqual([rep['items'][n]['points'] for n in (2, 21, 45)], [3, 2, 1])
        self.assertEqual(rep['items'][10]['words'], '200 ppm QAC')

    def test_a_report_that_does_not_add_up_is_unread(self):
        self.assertIn('score', dp._insi_report(report(out={2: 'x'}, score=90))[1])
        self.assertIn('form items', dp._insi_report(report(drop=(47,)))[1])
        self.assertIn('date', dp._insi_report(report(day='soon'))[1])
        page = report().replace('fa-check"></span> IN', 'fa-check"></span> MAYBE', 1)
        self.assertIn('does not read', dp._insi_report(page)[1])
        self.assertEqual(dp._insi_report('')[1], 'empty page')

    def test_the_directory(self):
        rows = dp._insi_list(directory([(1754, 'Sample Beef', '2170 FM 423 Suite 200', '100'),
                                        (2279, 'Sample Tacos &amp; More', '500 W Sample Pkwy', '77'),
                                        (2279, 'Sample Tacos &amp; More', '500 W Sample Pkwy', '77')]))
        self.assertEqual(rows, [('1754', 'Sample Beef', '2170 FM 423 Suite 200', '100'),
                                ('2279', 'Sample Tacos & More', '500 W Sample Pkwy', '77')])


class RecordTests(unittest.TestCase):

    def rec(self, **kw):
        loc = kw.pop('loc', '2279')
        client = kw.pop('client', CLIENT)
        rep, why = dp._insi_report(report(**kw))
        self.assertEqual(why, '')
        return dp._insi_record(rep, client, loc)

    def test_the_towns_score_ships_and_the_heading_is_the_tier(self):
        rec, why = self.rec(out={2: 'Observed TCS foods held above 41F;', 21: 'No CFM on site.',
                                 45: 'Deep clean needed of floors in walk in cooler.'},
                            other={10: ('IN', '200 ppm QAC'),
                                   33: ('IN', 'Use 3 compartment sink to sanitize until dish machine is repaired.')})
        self.assertEqual(why, '')
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['inspection_date']), (94, 94, '2026-12-07'))
        cited = [v for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY]
        self.assertEqual([(v[1], v[2]) for v in cited],
                         [('priority', '2: Observed TCS foods held above 41F'),
                          ('priority_foundation', '21: No CFM on site.'),
                          ('core', '45: Deep clean needed of floors in walk in cooler.')])
        notes = [v[2] for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]
        # a reading alone is not a note; words under an item left IN are
        self.assertEqual(notes, ['33: Use 3 compartment sink to sanitize until dish machine is repaired.'])
        self.assertEqual((rec['total_violations'], rec['priority_violations'], rec['core_violations']), (3, 1, 1))
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip'], rec['state'], rec['metro']),
                         ('Sample Taco House', '500 W Sample Pkwy', 'Little Elm', '75068', 'TX', 'DFW'))
        self.assertEqual(rec['source'], 'Town of Little Elm Health Inspections')
        self.assertEqual(rec['source_url'], 'https://www.instantinspector.com/app/pir.php?a=1&b=2279&detail=1')
        self.assertEqual(rec['source_id'], 'insi_2279_20261207')

    def test_what_was_used_is_not_a_note(self):
        rec, _ = self.rec(other={10: ('IN', 'Sani wipes'), 29: ('IN', 'Digital. QAC'), 5: ('NO', 'Not observed'),
                                 17: ('IN', 'Produce maxx'), 47: ('IN', 'Inspection by Sample Food Safety Group, LLC'),
                                 32: ('IN', 'Interior of refrigerator shelves are lightly soiled.'),
                                 31: ('IN', 'Soap dispenser not stocked.')})
        self.assertEqual([v[2] for v in rec['violations']],
                         ['31: Soap dispenser not stocked.', '32: Interior of refrigerator shelves are lightly soiled.'])
        self.assertTrue(all(v[0] == dp.NOTE_CATEGORY for v in rec['violations']))
        self.assertEqual(rec['risk_score'], 100)

    def test_pest_and_sewage_titles_never_ship_alone(self):
        rec, _ = self.rec(out={34: '', 20: ''})
        texts = [v[2] for v in rec['violations']]
        self.assertEqual(texts, ['20: Wastewater properly disposed', f'34: {dp.UP_ITEM_TITLES[34]}'])
        self.assertFalse(any(dp.has_active_pest_or_sewage(t) for t in texts))
        # what the inspector wrote does reach the text rule
        rec, _ = self.rec(out={34: 'Observed live cockroaches in the dish room. Contact pest control'})
        self.assertEqual(rec['violations'][0][2], '34: Observed live cockroaches in the dish room. Contact pest control')
        self.assertTrue(dp.has_active_pest_or_sewage(rec['violations'][0][2]))
        rec, _ = self.rec(out={34: 'Keep pest control service records on site'})
        self.assertFalse(dp.has_active_pest_or_sewage(rec['violations'][0][2]))

    def test_a_hidden_e_mail_address_takes_its_sentence_out(self):
        hidden = ('Contact <a href="/cdn-cgi/l/email-protection" class="__cf_email__" data-cfemail="aa">'
                  '[email&#160;protected]</a> to obtain health permit. Post permit in public view.')
        rec, _ = self.rec(out={30: hidden})
        self.assertEqual(rec['violations'][0][2], '30: Post permit in public view.')
        self.assertNotIn('email', ' '.join(v[2] for v in rec['violations']).lower())

    def test_only_routine_visits_ship(self):
        rec, why = self.rec(kind='Follow Up')
        self.assertIsNone(rec)
        self.assertEqual(why, 'type follow up')

    def test_places(self):
        rec, _ = self.rec(name='Sample Mart (Bakery)')
        self.assertEqual((rec['name'], rec['inspection_type']), ('Sample Mart', 'Routine (Bakery)'))
        rec, _ = self.rec(name='Sample Mart Meat Department')
        self.assertEqual((rec['name'], rec['inspection_type']), ('Sample Mart', 'Routine (Meat)'))
        rec, _ = self.rec(name='Sample Fruits (Kroger)')
        self.assertEqual((rec['name'], rec['inspection_type']), ('Sample Fruits', 'Routine'))
        # the report's town: a Frisco address on Little Elm's list stays Frisco; a slip is the client's town
        rec, _ = self.rec(town='Frisco, TX 75034')
        self.assertEqual((rec['city'], rec['zip']), ('Frisco', '75034'))
        rec, _ = self.rec(town='Little, TX 75068')
        self.assertEqual(rec['city'], 'Little Elm')
        rec, _ = self.rec(town='Little elm, TX 75068')
        self.assertEqual(rec['city'], 'Little Elm')
        rec, _ = self.rec(town='HONEY GROVE, TX 75446', client=dp.INSI_CLIENTS['fannin'])
        self.assertEqual(rec['city'], 'Honey Grove')
        rec, _ = self.rec(town='', client=dp.INSI_CLIENTS['fannin'])
        self.assertEqual((rec['city'], rec['zip'], rec['metro']), ('Bonham', '', ''))
        rec, _ = self.rec(name='Sample Elementary')
        self.assertEqual(rec['facility_kind'], 'school')
        for name, reason in (('Dollar General #8434', 'not a food business (by name)'),
                             ('Sample Tacos Food Truck', 'mobile, temporary or a stand (by name)'),
                             ('Sample Snow Cones', 'mobile, temporary or a stand (by name)')):
            rec, why = self.rec(name=name)
            self.assertIsNone(rec, name)
            self.assertEqual(why, reason)
        rec, why = self.rec(street='Lakefront Park')
        self.assertEqual((rec, why), (None, 'no street address'))

    def test_an_inspector_who_closes_the_place_makes_it_an_f(self):
        rec, _ = self.rec(out={23: 'No hot water. The restaurant must close until the water heater is repaired.'})
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['results']),
                         (65, 98, 'Closed by the inspector'))


class _Resp:
    def __init__(self, body, status=200, headers=None):
        self.content, self.status_code, self.headers = body.encode(), status, headers or {}


class FetchTests(unittest.TestCase):

    def run_fetch(self, pages, **kw):
        asked = []

        def get(url, params=None, **_kw):
            asked.append(dict(params))
            key = ('list', params['c']) if params.get('a') == 'list' else ('rep', str(params['b']))
            page = pages.get(key)
            if isinstance(page, _Resp):
                return page
            return _Resp(page) if page is not None else _Resp('', 404)

        session = mock.Mock()
        session.get.side_effect = get
        session.headers = {}
        with mock.patch.object(dp.requests, 'Session', return_value=session), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_note_source_lag'), \
                mock.patch.dict(dp.INSI_CLIENTS['littleelm'], {'min': 2}):
            out = dp.fetch_instant_inspector(since_date=kw.pop('since', '2026-01-01'), clients=['littleelm'], **kw)
        self.assertEqual(session.headers['User-Agent'], dp.NOMINATIM_USER_AGENT)
        return out, status, asked

    def pages(self):
        return {
            ('list', 6): directory([(11, 'Sample Taco House', '500 W Sample Pkwy', '94'),
                                    (12, 'Sample Old Grill', '9 Lake St', '100'),
                                    (13, 'Dollar General #1', '1 Main St', '100'),
                                    (14, 'Sample Odd Cafe', '2 Main St', '88')]),
            ('rep', '11'): report(out={2: 'Cheese at 46F.', 21: 'No CFM on site.', 45: 'Dirty floor.'}),
            ('rep', '12'): report(name='Sample Old Grill', street='9 Lake St', day='03/02/2025 9:00 am'),
            ('rep', '14'): report(name='Sample Odd Cafe', street='2 Main St', out={2: 'x'}, score=88),
        }

    def test_the_window_and_the_names_decide_what_ships(self):
        out, status, asked = self.run_fetch(self.pages())
        # the store by name is never opened; the report of 2025 is outside the window; one does not add up
        self.assertEqual([p.get('b') for p in asked], [None, '11', '12', '14'])
        self.assertEqual([(r['name'], r['risk_score']) for r in out], [('Sample Taco House', 94)])
        status.assert_not_called()

    def test_a_refusal_stops_the_run_at_once(self):
        pages = self.pages()
        pages[('rep', '11')] = _Resp('<html>Just a moment...</html>', 403)
        out, status, asked = self.run_fetch(pages)
        self.assertEqual(out, [])
        self.assertEqual(len(asked), 2, 'nothing asked after the refusal, and the refused page asked once')
        self.assertEqual(status.call_args.args[:2], (dp.INSI_GROUP, 'blocked'))

    def test_a_directory_made_private_ships_nothing_and_says_so(self):
        pages = self.pages()
        pages[('list', 6)] = _Resp('', 302)
        out, status, _asked = self.run_fetch(pages)
        self.assertEqual(out, [])
        self.assertEqual(status.call_args.args[1], 'error')
        self.assertIn('Little Elm', status.call_args.args[2])


class WiringTests(unittest.TestCase):

    def test_the_scores_are_the_towns_and_never_recomputed(self):
        for source in dp.INSI_SOURCES:
            self.assertEqual(jr.score_policy(source, 94), 'official', source)
            self.assertEqual(jr.tier_policy(source), 'fixed', source)

    def test_the_sunday_run_reads_it(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        sunday = next(line for line in text.splitlines() if line.strip().startswith('SUNDAY="')).split('"')[1].split()
        self.assertIn('instantinspector', sunday)
        with open(os.path.join(os.path.dirname(__file__), '..', 'dinescores_pipeline.py')) as f:
            self.assertIn("(('instantinspector', 'littleelm', 'sachse', 'pilotpoint', 'justintx', 'fannincounty',",
                          f.read())

    def test_the_site_is_read_as_dinescores(self):
        self.assertIn('DineScores', dp.NOMINATIM_USER_AGENT)
        self.assertNotIn('Mozilla', dp.NOMINATIM_USER_AGENT)


if __name__ == '__main__':
    unittest.main()
