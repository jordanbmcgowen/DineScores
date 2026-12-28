"""Auglaize County OH: the Baldwin Group's Ohio form read from rows in the
PDF reader's shape (check glyphs \\x01 / \\x02), the observations table set
from its own header, the name filter, the page's links and the fetch (made-up
places and people)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

ON, OFF = P.AGZ_CHECKED, P.AGZ_BOX


def _grid_row(y, item, status, title, col=0, dx=0.0):
    """One grid row as the reader gives it: the number, then each box a
    point or two below its status word."""
    labels = ('IN', 'OUT', 'N/A')
    xs = (48.0, 70.0, 96.0) if col == 0 else (339.0, 358.0, 384.0)
    row = [(y, (39.0 if col == 0 else 326.0) + dx, False, str(item))]
    for x, label in zip(xs, labels):
        row.append((y - 2, x + dx, False, ON if label == status else OFF))
        row.append((y, x + 9 + dx, False, label))
    row.append((y, (123.0 if col == 0 else 411.0) + dx, False, title))
    return row


def _page1(name='EXAMPLE GRILL LLC', date='10/06/2026', types=('Standard',), dx=0.0, outs=()):
    head = [
        [(768.0, 270.0, True, 'State of Ohio')],
        [(723.0, 35.0 + dx, True, 'Name of facility'), (723.0, 267.0 + dx, True, 'Check one'),
         (723.0, 375.0 + dx, True, 'License Number'), (723.0, 477.0 + dx, True, 'Date')],
        [(713.0, 36.0 + dx, False, name), (713.0, 374.0 + dx, False, '  1234'), (713.0, 478.0 + dx, False, date)],
        [(698.0, 35.0 + dx, True, 'Address'), (699.0, 267.0 + dx, True, 'City/State/Zip Code')],
        [(689.0, 37.0 + dx, False, '100 EXAMPLE RD.'), (689.0, 268.0 + dx, False, 'ST. MARYS   OH 45885')],
        [(675.0, 36.0 + dx, True, 'License holder'), (675.0, 429.0 + dx, True, 'Category/Descriptive')],
        [(664.0, 37.0 + dx, False, 'Sample Holder'), (664.0, 431.0 + dx, False, 'COMMERCIAL CLASS 3 <25,000 SQ. FT.')],
        [(650.0, 36.0 + dx, True, 'Type of inspection (check all that apply')],
        [(638.0, 45.0 + dx, False, 'Standard'), (638.0, 92.0 + dx, False, 'Critical Control Point (FSO)'),
         (638.0, 350.0 + dx, False, 'Follow Up')],
        [(637.0, 36.0 + dx, False, ON if 'Standard' in types else OFF),
         (637.0, 82.0 + dx, False, ON if 'Critical Control Point (FSO)' in types else OFF),
         (637.0, 341.0 + dx, False, ON if 'Follow Up' in types else OFF)],
        [(606.0, 163.0, True, 'FOODBORNE ILLNESS RISK FACTORS AND PUBLIC HEALTH INTERVENTIONS')],
    ]
    rows = [_grid_row(560 - 12 * i, i, 'OUT' if i in outs else 'IN', f'Item {i} title', dx=dx) for i in range(1, 23)]
    rows += [_grid_row(560 - 12 * (i - 23), i, 'OUT' if i in outs else 'N/A', f'Item {i} title', col=1, dx=dx)
             for i in range(23, 38)]
    return head + rows + [[(46.0, 34.0, False, 'As per HEA 5302A  The Baldwin Group, Inc. (11/19)')]]


def _page2(observations, dx=0.0, outs=()):
    rows = [
        [(767.0, 270.0, True, 'State of Ohio')],
        [(724.0, 35.0, True, 'Name of Facility Type of Inspection Date')],
        [(713.0, 36.0, False, 'EXAMPLE GRILL LLC sta 10/06/2026')],
        [(694.0, 261.0, True, 'GOOD RETAIL PRACTICES')],
    ]
    rows += [_grid_row(680 - 12 * (i - 38), i, 'OUT' if i in outs else 'IN', f'Item {i} title', dx=dx)
             for i in range(38, 54)]
    rows += [_grid_row(680 - 12 * (i - 54), i, 'OUT' if i in outs else 'IN', f'Item {i} title', col=1, dx=dx)
             for i in range(54, 67)]
    rows += [
        [(371.0, 231.0, True, 'Observations and Corrective Actions')],
        [(361.0, 145.0 + dx, False, 'Mark "X" in appropriate box for COS and R:')],
        [(349.0, 36.0 + dx, True, 'Item No.'), (349.0, 73.0 + dx, True, 'Code Section'),
         (349.0, 132.0 + dx, True, 'Priority Level'), (349.0, 191.0 + dx, True, 'Comment'),
         (349.0, 557.0 + dx, True, 'COS'), (349.0, 579.0 + dx, True, 'R')],
    ]
    y = 338.0
    for kind, *rest in observations:
        if kind == 'item':
            item, code, level, title, words, cos, rep = rest
            rows.append([(y, 45.0 + dx, False, str(item)), (y, 69.0 + dx, False, code),
                         (y, 151.0 + dx, False, level), (y, 188.0 + dx, False, title),
                         (y - 2, 559.0 + dx, False, ON if cos else OFF), (y - 2, 576.0 + dx, False, ON if rep else OFF)])
        else:
            words = rest[0]
            rows.append([(y, 69.0 + dx, False, 'Comment/ Obs'), (y, 188.0 + dx, False, words[0]),
                         (y - 2, 559.0 + dx, False, OFF), (y - 2, 576.0 + dx, False, OFF)])
            words = words[1:]
        for w in words:
            y -= 16 if w is words[0] else 8
            rows.append([(y, 188.0 + dx, False, w)])
        y -= 20
    rows += [
        [(96.0, 35.0 + dx, True, 'Person in Charge'), (96.0, 475.0 + dx, True, 'Date')],
        [(67.0, 38.0 + dx, False, 'A. SPECIALIST   RS/SIT# 0000'), (67.0, 376.0, False, 'Auglaize County Health Department')],
    ]
    return rows


def _pages(*pages):
    """Each row in the reader's order: by x."""
    return [[sorted(r, key=lambda c: c[1]) for r in p] for p in pages]


OBS = [
    ('item', 28, '3717-1-07.1(A)', 'C', 'Storage: separation.',
     ['Hand soap stored above cups in the back room.', 'Mabel moved it during the inspection.'], True, False),
    ('item', 54, '3717-1-04.4(A)(2)', 'NC', 'Equipment - Good Repair and Proper Adjustment - Intact, Tight, Adjusted per',
     ['The gasket on the walk-in cooler door is torn.'], False, True),
    ('item', 54, '3717-1-04.1(A)', 'NC', 'Nonfood-contact surfaces - materials.', ['A shelf is corroded.'], False, False),
    ('note', ['Discussed cold holding temperatures.', 'Otis is not working today.']),
]


class AuglaizeReportTest(unittest.TestCase):

    def setUp(self):
        self.rep = P._agz_report(_pages(_page1(outs=(28,)), _page2(OBS, outs=(54, 62))))

    def test_header_and_types(self):
        r = self.rep
        self.assertEqual((r['name'], r['licence'], r['date']), ('EXAMPLE GRILL LLC', '1234', '2026-10-06'))
        self.assertEqual((r['street'], r['city'], r['zip']), ('100 EXAMPLE RD.', 'ST. MARYS', '45885'))
        self.assertEqual(r['types'], ['Standard'])
        self.assertNotIn('Sample Holder', repr(r))        # the licence holder is never read
        self.assertNotIn('SPECIALIST', repr(r))           # nor the specialist

    def test_grid_and_rows(self):
        r = self.rep
        self.assertEqual(len(r['grid']), 66)
        self.assertEqual(sorted(i for i, s in r['grid'].items() if s == 'OUT'), [28, 54, 62])
        self.assertEqual([it['item'] for it in r['items']], [28, 54, 54])
        self.assertTrue(r['items'][0]['cos'])
        self.assertTrue(r['items'][1]['repeat'])
        self.assertEqual(r['items'][0]['title'], 'Storage: separation.')
        self.assertTrue(r['items'][0]['words'].startswith('Hand soap stored'))
        self.assertEqual(len(r['notes']), 1)
        self.assertTrue(r['stopped'])
        self.assertEqual(P._agz_unread(r), '')

    def test_record(self):
        rec, why, dropped = P._agz_record('Example Grill', 'https://example.com/r.pdf', self.rep)
        self.assertEqual(why, '')
        # 28 critical (priority); 54 twice counts once; 62 marked OUT with no
        # row ships its form title: 100 - 5 - 1 - 1
        self.assertEqual((rec['priority_violations'], rec['core_violations'], rec['risk_score']), (1, 2, 93))
        self.assertEqual((rec['name'], rec['city'], rec['zip'], rec['state']), ('Example Grill', 'St. Marys', '45885', 'OH'))
        texts = [v[2] for v in rec['violations']]
        self.assertTrue(texts[0].startswith('28: Storage: separation. Hand soap stored above cups'))
        self.assertIn('Corrected on site', texts[0])
        self.assertIn('Adjusted per The gasket on the walk-in cooler door is torn', texts[1])
        self.assertIn('Repeat violation', texts[1])
        self.assertIn('62: Item 62 title', texts)
        notes = [v[2] for v in rec['violations'] if v[0] == P.NOTE_CATEGORY]
        self.assertEqual(notes, ['Discussed cold holding temperatures.'])
        # the sentences naming someone never ship
        self.assertNotIn('Mabel', repr(rec))
        self.assertNotIn('Otis', repr(rec))
        self.assertEqual(dropped, 2)
        self.assertEqual(rec['source_url'], 'https://example.com/r.pdf')
        self.assertTrue(rec['source_id'].startswith('agz_1234_20261006_'))

    def test_shifted_layout(self):
        """Some reports are drawn a dozen points left: the observations table's
        header sets the columns."""
        rep = P._agz_report(_pages(_page1(dx=-12.0, outs=(28,)), _page2(OBS, dx=-12.0, outs=(54, 62))))
        self.assertEqual(P._agz_unread(rep), '')
        self.assertEqual([(it['item'], it['level'], it['code']) for it in rep['items']],
                         [(28, 'C', '3717-1-07.1(A)'), (54, 'NC', '3717-1-04.4(A)(2)'), (54, 'NC', '3717-1-04.1(A)')])
        rec, _why, _n = P._agz_record('Example Grill', 'https://example.com/r.pdf', rep)
        self.assertEqual(rec['risk_score'], 93)

    def test_follow_up_and_unread(self):
        rep = P._agz_report(_pages(_page1(types=('Standard', 'Follow Up')), _page2([])))
        rec, why, _n = P._agz_record('Example Grill', 'https://example.com/r.pdf', rep)
        self.assertIsNone(rec)
        self.assertIn('follow-up', why)
        clean = P._agz_report(_pages(_page1(), _page2([])))
        rec, _why, _n = P._agz_record('Example Grill', 'https://example.com/r.pdf', clean)
        self.assertEqual((rec['risk_score'], rec['total_violations']), (100, 0))
        broken = P._agz_report(_pages(_page1()[:12], _page2([])[:6]))
        with self.assertRaises(P._AgzUnread):
            P._agz_record('Example Grill', 'https://example.com/r.pdf', broken)

    def test_convenience_store_ships_nothing(self):
        rec, why, _n = P._agz_record('Example Fuel Mart', 'https://example.com/r.pdf', self.rep)
        self.assertIsNone(rec)
        self.assertTrue(why)

    def test_named(self):
        self.assertTrue(P._agz_named('This was corrected by Mabel.'))
        self.assertTrue(P._agz_named('CORRECTED BY MABEL.'))
        self.assertFalse(P._agz_named('Lids were not closed on the dumpsters.'))
        self.assertFalse(P._agz_named('DISCARDED DURING THE INSPECTION.'))
        self.assertFalse(P._agz_named('Cook was seen donning gloves without washing hands.'))


PAGE_HTML = '''<ul>
 <li class="accordion-item"> <div class="accordion-title"><h3>Example Grill</h3></div>
  <div class="accordion-description"><p><a href="https://irp.cdn-website.com/9e2cac4f/files/uploaded/example-grill-12012021.pdf">03/01/2023</a></p>
  <p><a href="https://irp.cdn-website.com/9e2cac4f/files/uploaded/EXAMPLE+GRILL+10062026.PDF">10/06/2026</a></p>
  <p><a href="https://example.com/elsewhere.pdf">10/07/2026</a></p></div></li>
 <li class="accordion-item"> <div class="accordion-title"><h3>Sample Caf&eacute; &amp; Deli</h3></div>
  <div class="accordion-description"><p><a href="https://irp.cdn-website.com/9e2cac4f/files/uploaded/SAMPLE+CAFE+09152026-ab12cd34.PDF">09/15/2026</a></p></div></li>
</ul>'''


class AuglaizeLinksTest(unittest.TestCase):

    def test_links(self):
        links = P._agz_links(PAGE_HTML)
        self.assertEqual([(p, u.rsplit('/', 1)[1], d) for p, u, d in links], [
            ('Example Grill', 'example-grill-12012021.pdf', ['2023-03-01', '2021-12-01']),
            ('Example Grill', 'EXAMPLE+GRILL+10062026.PDF', ['2026-10-06', '2026-10-06']),
            ('Sample Café & Deli', 'SAMPLE+CAFE+09152026-ab12cd34.PDF', ['2026-09-15', '2026-09-15']),
        ])


class _Resp:
    def __init__(self, content, status=200):
        self.content, self.status_code = content, status


class AuglaizeFetchTest(unittest.TestCase):

    def test_fetch(self):
        html = PAGE_HTML.replace('</ul>', ''.join(
            f'<li class="accordion-item"><h3>Filler {i}</h3></li>' for i in range(P.AGZ_MIN_PLACES)) + '</ul>')
        reports = {b'%PDF october': _pages(_page1(outs=(28,)), _page2(OBS, outs=(54, 62))),
                   b'%PDF september': _pages(_page1(date='09/15/2026'), _page2([]))}
        asked = []

        def get(url, timeout=None):
            asked.append(url)
            if url == P.AGZ_PAGE:
                return _Resp(html.encode())
            return _Resp(b'%PDF september' if 'SAMPLE' in url else b'%PDF october')

        session = mock.Mock()
        session.get.side_effect = get
        session.headers = {}
        with mock.patch.object(P.requests, 'Session', return_value=session), \
                mock.patch.object(P, '_oc_pdf_text_rows', side_effect=lambda data: reports[data]), \
                mock.patch.object(P, 'AGZ_DELAY', 0), \
                mock.patch.object(P, '_backfill_until', return_value='2026-12-27'), \
                mock.patch.object(P, '_note_source_lag'):
            recs = P.fetch_auglaize_oh(since_date='2026-10-01')
        # the 2021 file (labelled 2023) is outside the window and never read;
        # the September one is read (a label can be off) and its report's
        # own date keeps it out; the link to another host is never followed
        self.assertEqual([u.rsplit('/', 1)[1] for u in asked[1:]],
                         ['SAMPLE+CAFE+09152026-ab12cd34.PDF', 'EXAMPLE+GRILL+10062026.PDF'])
        self.assertEqual(len(recs), 1)
        self.assertEqual((recs[0]['name'], recs[0]['inspection_date'], recs[0]['source']),
                         ('Example Grill', '2026-10-06', P.AGZ_SOURCE))


if __name__ == '__main__':
    unittest.main()
