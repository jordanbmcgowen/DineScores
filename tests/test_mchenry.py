"""McHenry County IL (ABS PHIMS): the 20-row name search read in full, and
report entries into records (entries in the shape the reader gives them,
made-up places and people)."""
import logging
import re
import unittest
from unittest import mock

import dinescores_pipeline as P


# ── a stand-in for the county's search: LIKE '%<input>%', newest 20 ─────────
def like_regex(pattern):
    """The input box's SQL Server LIKE text as a regex (contains match)."""
    out, i = [], 0
    while i < len(pattern):
        c = pattern[i]
        if c == '_':
            out.append('.')
        elif c == '%':
            out.append('.*')
        elif c == '[':
            j = pattern.index(']', i + 2)       # a ']' can only be the first member
            body = pattern[i + 1:j]
            neg = body.startswith('^')
            body = body[1:] if neg else body
            out.append('[' + ('^' if neg else '') + ''.join(re.escape(ch) for ch in body) + ']')
            i = j
        else:
            out.append(re.escape(c))
        i += 1
    return re.compile(''.join(out), re.I | re.S)


class FakeSite:
    """Every search answers the newest 20 rows whose establishment or site
    name contains the pattern, as the county's page does."""

    def __init__(self, rows):
        self.rows = sorted(rows, key=lambda r: (r['date'], r['number']), reverse=True)
        self.queries = []
        self.reports = {}

    def search(self, query):
        if len(query) < 3:
            return 'page:' + query, []
        self.queries.append(query)
        rx = like_regex(query)
        hits = [dict(r) for r in self.rows if rx.search(r['site']) or rx.search(r['establishment'])]
        return 'page:' + query, hits[:P.PHM_ROWS]

    def view(self, page, query, button):
        return self.reports.get(button, b'')


WORDS = ('Alder', 'Birch', 'Cedar', 'Dogwood', 'Elm', 'Fir', 'Ginkgo', 'Hazel', 'Ivy', 'Juniper', 'Koa',
         'Larch', 'Maple', 'Nutmeg', 'Oak', 'Pine', 'Quince', 'Rowan', 'Spruce', 'Teak', 'Umbra', 'Vine',
         'Walnut', 'Xylo', 'Yew', 'Zelkova')
KINDS = ('Pizza', 'Grill', 'Cafe', 'Tap', 'Diner', 'Bakery', "& Sons", 'Elementary School', 'Kitchen #%d')


def make_rows(n, days):
    """n made-up visits over `days` days, numbered in entry order."""
    rows = []
    for i in range(n):
        word, kind = WORDS[i % len(WORDS)], KINDS[(i * 7) % len(KINDS)]
        name = f'{word} {kind}' % ((i % 40,) if '%d' in kind else ())
        if i % 5 == 0:
            name = WORDS[(i * 3) % len(WORDS)] + ' ' + name
        day = 1 + (i * days) // n
        rows.append({'number': 9000 + i, 'button': f'GVInspections$ctl{i:04d}$BtnView',
                     'establishment': name.upper(), 'site': name.upper(), 'address': f'{100 + i} E MAIN ST',
                     'type': 'Full', 'date': f'2026-12-{day:02d}'})
    return rows


class PatternTest(unittest.TestCase):

    def test_classes(self):
        self.assertEqual(P._phm_pattern((P.PHM_ALL, P.PHM_ALL, P.PHM_ALL)), '___')
        self.assertEqual(P._phm_class(('a',)), 'a')
        self.assertEqual(P._phm_class(('a', 'b')), '[ab]')
        self.assertEqual(P._phm_class(("'",)), "[']")
        self.assertEqual(P._phm_class(('-', 'a')), '[a-]')              # a hyphen goes last: it is not a range
        rest = P._phm_class((P.PHM_REST,))
        self.assertTrue(rest.startswith('[^') and rest.endswith('-]'))
        self.assertEqual(len(rest), len(P.PHM_ATOMS) + 3)               # every named character is excluded
        # a class that holds 'rest' is written as what it leaves out
        self.assertEqual(P._phm_class((P.PHM_REST,) + P.PHM_ATOMS[2:]), '[^ e]')

    def test_a_literal_matches_itself(self):
        self.assertEqual(P._phm_literal('A_B [C] 50%'), 'A[_]B [[]C] 50[%]')
        rx = like_regex(P._phm_literal("50% OFF [DELI]_1"))
        self.assertTrue(rx.search("50% off [deli]_1"))
        self.assertFalse(rx.search("50x off [deli]a1"))

    def test_children_match_what_the_parent_did(self):
        names = ["JOE'S PIZZA #12", 'ÉCOLE CAFÉ', 'A1 BAR', 'THE 3RD-STREET GRILL & TAP', 'MR. TACO']
        rows = [{'site': n, 'establishment': n} for n in names]
        todo, seen = [(P.PHM_ALL, P.PHM_ALL, P.PHM_ALL)], 0
        while todo and seen < 400:
            pos = todo.pop()
            seen += 1
            kids = P._phm_split(pos, rows if seen % 2 else ())
            if not kids:
                self.assertEqual(len(pos), P.PHM_MAX_LITERAL)
                continue
            parent = like_regex(P._phm_pattern(pos))
            literal = all(len(p) == 1 for p in pos)
            for name in names:
                hit = any(like_regex(P._phm_pattern(k)).search(name) for k in kids)
                if literal:
                    # a literal's children are the names where a character follows it
                    longer = like_regex(P._phm_pattern(pos) + '_').search(name)
                    self.assertEqual(bool(hit), bool(longer), (P._phm_pattern(pos), name))
                else:
                    self.assertEqual(bool(hit), bool(parent.search(name)), (P._phm_pattern(pos), name))
            todo.extend(k for k in kids if any(like_regex(P._phm_pattern(k)).search(n) for n in names))

    def test_a_split_follows_the_listed_names(self):
        rows = [{'site': 'MAPLE ELEMENTARY SCHOOL', 'establishment': ''}, {'site': 'OAK ELEMENTARY', 'establishment': ''}]
        kids = P._phm_split((('e',), ('l',), ('e',), ('m',)), rows)
        self.assertEqual([P._phm_pattern(k)[:5] for k in kids][0], 'eleme')
        self.assertEqual(len(kids), 2)                                  # 'eleme' and every other character
        self.assertTrue(P._phm_pattern(kids[1]).startswith('elem[^e]') or 'e' not in kids[1][-1])
        self.assertEqual(P._phm_split(tuple((c,) for c in 'element'), rows), [])


class CrawlTest(unittest.TestCase):

    def crawl(self, rows, since):
        site = FakeSite(rows)
        with mock.patch.object(P.time, 'sleep'):
            found, n, capped, whole = P._phm_crawl(site, since)
        return site, found, n, capped, whole

    def test_every_visit_of_the_window_is_found(self):
        rows = make_rows(420, 24)
        for since in ('2026-12-22', '2026-12-16', '2026-12-08'):
            site, found, n, capped, whole = self.crawl(rows, since)
            want = {r['number'] for r in rows if r['date'] >= since}
            self.assertTrue(whole)
            # phrases twenty visits share ('ELEMENTARY SCHOOL') stay full at
            # their longest; their visits are found through their other words
            self.assertEqual(want - set(found), set(), since)
            self.assertLess(n, 60 + 8 * len(want), (since, n, len(want)))
            self.assertTrue(all(len(q) >= 3 for q in site.queries))

    def test_a_short_answer_is_not_split(self):
        rows = make_rows(15, 3)
        site, found, n, capped, whole = self.crawl(rows, '2026-12-01')
        self.assertEqual((n, len(found)), (1, 15))

    def test_a_full_answer_older_than_the_window_is_not_split(self):
        rows = make_rows(200, 20)
        site, found, n, capped, whole = self.crawl(rows, '2026-12-25')
        self.assertEqual(n, 1)

    def test_one_name_with_twenty_visits_is_reported_not_looped_on(self):
        rows = make_rows(30, 3)
        for i in range(25):
            rows.append({'number': 9500 + i, 'button': f'b{i}', 'establishment': 'SAMENAME', 'site': 'SAMENAME',
                         'address': f'{i} OAK ST', 'type': 'Full', 'date': '2026-12-03'})
        site, found, n, capped, whole = self.crawl(rows, '2026-12-01')
        self.assertTrue(capped)                                         # 'samenam' is still full at its longest
        self.assertLess(n, 400)

    def test_the_deadline_cuts_the_crawl(self):
        rows = make_rows(420, 24)
        with mock.patch.object(P, '_past_deadline', return_value=True):
            site, found, n, capped, whole = self.crawl(rows, '2026-12-08')
        self.assertEqual((n, whole), (0, False))


# ── report entries ──────────────────────────────────────────────────────────
def entry(x, y, text, w=100.0, h=11.0):
    return (x, y, w, h, [(2.0, 2.0, text)])


def block(y, lines, x=20.8, w=569.7, h=300.0):
    return (x, y, w, h, [(600.0 - 11 * i, 2.0, ln) for i, ln in enumerate(lines)])


def make_pages(name='EXAMPLE TAQUERIA', address='12 E MAIN STREET', city='CRYSTAL LAKE', zip5='60014',
               date='12/21/2026', purpose='Full', risk='Risk Classification II', out=(), obs=(), comments=(),
               temps=()):
    head = P.PHM_HEAD
    page1 = [entry(*head['date'], date), entry(*head['name'], name), entry(*head['address'], address),
             entry(*head['city'], city), entry(*head['zip'], zip5), entry(*head['purpose'], purpose),
             entry(*head['risk'], risk),
             entry(251.5, 703.6, '555-0100'), entry(386.7, 704.1, 'PExample@example.gov'),
             entry(187.4, 669.7, 'Pat Example, .'), entry(113.5, 44.0, 'Pat Example'), entry(88.2, 22.1, 'Sam Inspector')]
    for column, x in ((P.PHM_GRID_Y[0], 36.6), (P.PHM_GRID_Y[1], 325.4)):
        for item, y in column.items():
            page1.append(entry(x, y, 'OUT' if item in out else 'IN', 54.0))
    page2 = [block(460.9, list(temps), h=172.3)] if temps else []
    page2.append(block(306.0, ['Administrative. 2nd and subsequent re-inspections for the same violation require',
                               'the payment of the established reinspection fee.'], h=140.9))
    page2.append(entry(21.0, 259.4, 'Pat Example'))
    page3 = [entry(92.6, 728.3, name), block(64.2, list(obs), h=617.9)]
    page6 = [block(439.4, ['Administrative. Priority Foundation or Hazard Analysis Critical Control Point (HACCP)',
                           'Plan deviations shall be corrected within ten (10) calendar days.'], h=294.5)]
    if comments:
        page6.append(block(99.0, list(comments), h=302.1))
    return [page1, page2, page3, [], [], page6, []]


OBS = [
    '2nd and subsequent re-inspections for the same violation require the payment of the established reinspection',
    'fee. Any request for an extension of time to complete certain corrective action must be made in writing.',
    'Hot holding of samosas at the front counter without a hand sink. Items were discarded.',
    'Item #3',
    'Section 3 (Pf) PIC does not demonstrate the responsibility of preventing the transmission of foodborne',
    'disease by employees. Review related section(s) of the food code.   Reference 2-102.11(C)(2).',
    'Section 3 (Pf) PIC did not demonstrate knowledge of exclusion or restriction of Food Employees. Reference',
    '2-102.11(C)(17).',
    'PIC could not provide an employee illness reporting policy. Provided a copy and all employees signed.',
    'Corrected onsite.',
    'Item #16',
    'Section 16 (P) Quaternary ammonium sanitizer is not consistent with the label. Reference 4-501.114.',
    'Observed the sanitizer at the three compartment sink at 100PPM. Correct by 12/31/2026.',
    'Item #38',
    'Section 38 (C) Outer openings are not protected against the entry of insects and rodents. Reference 6-202.15.',
    'Item #47',
    '47 (C) Gaskets on the cooler door(s) are cracked or missing. Replace the damaged gaskets. Reference 4-501.11.',
    'Section 47 (C) Equipment in disrepair. Maintain equipment in good repair. Reference 4-501.11.',
    'Observed a torn gasket on the prep cooler. Spoke with Robin Placeholder about the repair.',
    'Correct by next routine inspection. Administrative. It is the responsibility of the operator to correct core',
    'violations  by the next routine inspection. The Department will evaluate compliance during the next routine',
    'inspection. Reference McHenry County Public Health Ordinance, Article III, Section §8.04.150 (F (c)).',
]


class ReportTest(unittest.TestCase):

    def test_header_and_grid(self):
        rep, why = P._phm_report(pages=make_pages(out=(3, 16), obs=OBS))
        self.assertEqual(why, '')
        self.assertEqual((rep['name'], rep['address'], rep['city'], rep['zip'], rep['date'], rep['purpose']),
                         ('EXAMPLE TAQUERIA', '12 E MAIN STREET', 'CRYSTAL LAKE', '60014', '2026-12-21', 'Full'))
        self.assertEqual(rep['out'], [3, 16])
        # the phone, the e-mail, the permit holder and the signatures are never read
        for private in ('555-0100', 'example.gov', 'Pat Example', 'Sam Inspector'):
            self.assertNotIn(private, repr(rep))

    def test_reports_that_do_not_read(self):
        self.assertEqual(P._phm_report(pages=make_pages()[:2])[0], None)
        pages = make_pages()
        pages[0] = [e for e in pages[0] if e[4][0][2] not in ('IN', 'OUT')]
        self.assertEqual(P._phm_report(pages=pages), (None, 'the grid did not read'))
        pages = make_pages(date='not a date')
        self.assertEqual(P._phm_report(pages=pages), (None, 'the header did not read'))
        pages = make_pages()
        pages[0].append(entry(36.6, 300.0, 'OUT'))
        self.assertEqual(P._phm_report(pages=pages), (None, 'a status off the grid'))

    def test_items_and_their_citations(self):
        before, items = P._phm_items(OBS)
        self.assertEqual([i['item'] for i in items], [3, 16, 38, 47])
        self.assertEqual([[t for t, _ in i['cites']] for i in items],
                         [['priority_foundation', 'priority_foundation'], ['priority'], ['core'], ['core', 'core']])
        # a reference wrapped onto the next line stays with the standard sentence
        self.assertTrue(items[0]['cites'][1][1].endswith('2-102.11(C)(17).'))
        self.assertEqual(items[0]['words'][0][:22], 'PIC could not provide ')
        self.assertEqual(len(before), 3)

    def test_lines(self):
        rep, _ = P._phm_report(pages=make_pages(out=(3, 16), obs=OBS, temps=('Cooler: 34f', 'Salami: 41f'),
                                                comments=('The prep fridge runs warm near the grill.',)))
        lines, notes = P._phm_lines(rep)
        by_item = {ln[2].split(':')[0]: ln for ln in lines}
        self.assertEqual(sorted(by_item), ['16', '3', '38', '47'])
        self.assertEqual(by_item['3'][1], 'priority_foundation')
        self.assertTrue(by_item['3'][2].startswith('3: PIC could not provide an employee illness reporting policy.'))
        self.assertIn('Corrected onsite.', by_item['3'][2])
        self.assertNotIn('Review related section', by_item['3'][2])     # the standard sentence stays out
        self.assertEqual(by_item['16'][1], 'priority')
        self.assertIn('100PPM', by_item['16'][2])
        # no words of the inspector's and a standard sentence that names pests: the item's title
        self.assertEqual(by_item['38'][1:], ['core', '38: Insects, rodents, and animals not present'])
        text = by_item['47'][2]
        self.assertTrue(text.startswith('47: Observed a torn gasket on the prep cooler.'))
        self.assertNotIn('Robin', text)                                 # a sentence that names someone
        self.assertNotIn('Administrative', text)
        self.assertNotIn('Ordinance', text)
        self.assertNotIn('Correct by', text)                            # a deadline is not a finding
        note_texts = [n[2] for n in notes]
        self.assertIn('Hot holding of samosas at the front counter without a hand sink. Items were discarded.', note_texts)
        self.assertIn('The prep fridge runs warm near the grill.', note_texts)
        self.assertIn('Temperatures recorded: Cooler: 34f; Salami: 41f', note_texts)
        self.assertFalse(any('reinspection fee' in t or 'extension of time' in t for t in note_texts))
        temp = [n for n in notes if n[2].startswith('Temperatures')][0]
        self.assertEqual(temp[1], P.NOTE_TIER_ON_CITED)

    def test_deadlines_and_repeat_counters(self):
        rep, _ = P._phm_report(pages=make_pages(obs=[
            'Item #49', 'Section 49 (C) Soil residue present on non-food contact surface(s). Reference 4-602.13.',
            'Observed fan guards in the walk in freezer to have an accumulation of dust. correct by next routine',
            'inspection. First repeat.',
            'Item #37', 'Section 37 (C) Bulk foods do not have allergen disclosure information. Reference 3-602.12.',
            '1st repeat violation.',
            'Item #16', 'Section 16 (Pf) Food contact surfaces not clean to sight and touch. Reference 4-601.11(A).',
            'Ice machine interior soiled. Correct by 12/31/2026.']))
        lines, _notes = P._phm_lines(rep)
        self.assertEqual([ln[2] for ln in lines], [
            '16: Ice machine interior soiled.',
            '37: Bulk foods do not have allergen disclosure information. Repeat violation.',
            '49: Observed fan guards in the walk in freezer to have an accumulation of dust. Repeat violation.'])

    def test_words_typed_on_the_reference_line(self):
        # a report typed as one paragraph: the words follow the reference on
        # its own line; a reference with no full stop ends at the line's end
        before, items = P._phm_items([
            'Item #48',
            'Section 48 (Pf) The concentration of the sanitizing solution was not determined. Reference 4-501.116. Chlorine',
            'test strips not available for the ware wash machine. Utilize the 3',
            'compartment sink for sanitization. Correct by 12-24-26.',
            'Item #49',
            'Section 49 (C) The 3-compartment sink does not hold water.  Reference 4-501.17',
            'Observed no basins able to hold water with drain arms. Correct by 12/11/26. During',
            're-inspection the plugs had not been repaired.'])
        self.assertEqual(items[0]['cites'], [['priority_foundation',
                         'The concentration of the sanitizing solution was not determined. Reference 4-501.116.']])
        self.assertEqual(' '.join(items[0]['words']), 'Chlorine test strips not available for the ware wash machine. '
                         'Utilize the 3 compartment sink for sanitization. Correct by 12-24-26.')
        self.assertEqual(items[1]['cites'][0][1], 'The 3-compartment sink does not hold water.  Reference 4-501.17')
        self.assertTrue(items[1]['words'][0].startswith('Observed no basins'))

    def test_readings_in_brackets_and_words_that_say_nothing(self):
        rep, _ = P._phm_report(pages=make_pages(obs=[
            'Item #16', "Section 16 (P) Quaternary ammonium sanitizer is not consistent with the label. Reference 4-501.114.",
            'Observed the sanitizer basin testing at 100 PPM, PIC remade the basin to the right PPM (300). Corrected onsite.',
            'Item #36', 'Section 36 (C) A thermometer is not provided in all cold holding units. Reference 4-204-112.',
            'Corrected onsite.',
            'Item #57', 'Section 57 (C) Facility is not in compliance with the food handler training requirements. Reference',
            'IAC Section 750.230.', 'Documentation not provided, correct by next routine inspection.']))
        lines, _notes = P._phm_lines(rep)
        self.assertEqual([ln[2] for ln in lines], [
            '16: Observed the sanitizer basin testing at 100 PPM, PIC remade the basin to the right PPM 300. Corrected onsite.',
            '36: A thermometer is not provided in all cold holding units. Corrected on site.',
            '57: Documentation not provided.'])

    def test_an_item_marked_out_and_not_written_up_ships_its_title(self):
        rep, _ = P._phm_report(pages=make_pages(out=(10,), obs=['No violations observed at time of inspection.']))
        lines, notes = P._phm_lines(rep)
        self.assertEqual(lines, [[lines[0][0], 'priority_foundation',
                                  '10: Adequate handwashing sinks properly supplied and accessible']])

    def test_a_standard_sentence_ships_when_the_inspector_wrote_nothing(self):
        rep, _ = P._phm_report(pages=make_pages(obs=[
            'Item #36', 'Section 36 (C) A thermometer is not provided in all cold holding units. Reference 4-204-112.']))
        lines, _notes = P._phm_lines(rep)
        self.assertEqual(lines[0][1:], ['core', '36: A thermometer is not provided in all cold holding units.'])

    def test_curly_quotes_in_an_entry_read_as_characters(self):
        # entries are drawn in a base font: byte 0x92 is an apostrophe, not U+0092
        self.assertEqual(P._phm_cp1252('children\x92s \x93hot\x94 sink \x96 caf\xe9'),
                         'children\u2019s \u201chot\u201d sink \u2013 caf\xe9')
        self.assertEqual(P._phm_cp1252('plain text'), 'plain text')

    def test_record(self):
        rep, _ = P._phm_report(pages=make_pages(out=(3, 16), obs=OBS))
        row = {'number': 87001, 'button': 'b', 'establishment': 'EXAMPLE FOODS LLC', 'site': 'EXAMPLE TAQUERIA',
               'address': '12 E MAIN STREET', 'type': 'Full', 'date': '2026-12-21'}
        rec = P._phm_record(row, rep, 'Example Taqueria', '')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Example Taqueria', '12 E Main Street', 'Crystal Lake', 'IL', '60014'))
        # items 3 (Pf), 16 (P), 38 (C), 47 (C): each once
        self.assertEqual(rec['risk_score'], 100 - 2 - 5 - 1 - 1)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations'],
                          rec['total_violations']), (1, 1, 2, 4))
        self.assertEqual((rec['source'], rec['source_id'], rec['source_url'], rec['inspection_date']),
                         (P.PHM_SOURCE, 'phm_87001', P.PHM_URL, '2026-12-21'))
        self.assertIsNone(rec['original_score'])


class FetchTest(unittest.TestCase):

    def setUp(self):
        self._saved = (P._FRESHNESS, dict(P._FRESHNESS_HOLDS), dict(P._GROUP_STATUS), dict(P._GROUP_NOTES),
                       P._FETCH_DEADLINE)
        P._FRESHNESS = None
        P._FRESHNESS_HOLDS.clear(); P._GROUP_STATUS.clear(); P._GROUP_NOTES.clear()
        P._FETCH_DEADLINE = None
        self._level = P.log.level
        P.log.setLevel(logging.ERROR)

    def tearDown(self):
        P.log.setLevel(self._level)
        P._FRESHNESS = self._saved[0]
        P._FRESHNESS_HOLDS.clear(); P._FRESHNESS_HOLDS.update(self._saved[1])
        P._GROUP_STATUS.clear(); P._GROUP_STATUS.update(self._saved[2])
        P._GROUP_NOTES.clear(); P._GROUP_NOTES.update(self._saved[3])
        P._FETCH_DEADLINE = self._saved[4]

    def run_fetch(self, rows, reports, since='2026-12-20'):
        site = FakeSite(rows)
        site.reports = {r['button']: b'%PDF-' + str(r['number']).encode() for r in rows if r['number'] in reports}

        def fake_report(pdf=None, pages=None):
            number = int(pdf[5:])
            return P._phm_report(pages=reports[number]) if reports[number] is not None else (None, 'the grid did not read')

        real = P._phm_report
        with mock.patch.object(P, '_PhmSite', return_value=site), mock.patch.object(P.time, 'sleep'), \
                mock.patch.object(P, '_phm_report', side_effect=lambda pdf=None, pages=None:
                                  real(pages=pages) if pages is not None else fake_report(pdf)), \
                mock.patch.object(P, 'datetime', wraps=P.datetime) as dt:
            dt.now.return_value = P.datetime(2026, 12, 24, 6, 0, 0)
            dt.strptime = P.datetime.strptime
            records = P.fetch_mchenry(since_date=since)
        return records, site

    def rows(self):
        def row(number, site, address, kind, date, est=None):
            return {'number': number, 'button': f'GVInspections$ctl{number}$BtnView', 'establishment': est or site,
                    'site': site, 'address': address, 'type': kind, 'date': date}
        return [
            row(87010, 'EXAMPLE TAQUERIA', '12 E MAIN STREET', 'Full', '2026-12-21', est='EXAMPLE FOODS LLC'),
            row(86400, 'EXAMPLE TAQUERIA', '12 E MAIN STREET', 'Re-inspection', '2026-08-20'),
            row(86300, 'EXAMPLE TAQUERIA', '12 E MAIN STREET', 'Full', '2026-08-10'),
            row(85100, 'EXAMPLE TAQUERIA', '12 E MAIN STREET', 'Full', '2026-02-02'),
            row(83100, 'EXAMPLE TAQUERIA', '12 E MAIN STREET', 'Full', '2025-06-02'),
            row(80100, 'EXAMPLE TAQUERIA', '12 E MAIN STREET', 'Full', '2024-06-02'),
            row(86350, 'EXAMPLE TAQUERIA', '900 W ELM ST', 'Full', '2026-09-01'),       # a namesake elsewhere
            row(87011, 'MAPLE DINER', '5 OAK ST', 'Partial', '2026-12-22'),
            row(87012, 'MAPLE DINER', '5 OAK ST', 'Complaint', '2026-12-22'),
            row(87013, 'BIRCH SHELL GAS STATION', '7 OAK ST', 'Full', '2026-12-22'),
            row(87014, 'CEDAR ELEMENTARY SCHOOL', '9 OAK ST', '30 Days Full Operational', '2026-12-22'),
            row(87015, 'FIR CAFE', '11 OAK ST', 'Full', '2026-12-23'),
            row(87017, 'EXAMPLE COUNTY ADULT CORRECTION FACILITY', '2200 N SEMINARY AVE', 'Full', '2026-12-23'),
            row(87016, 'ELM GRILL', 'ROUTE 14', 'Full', '2026-12-23'),
        ]

    def test_window_visits_and_the_visits_before_them(self):
        reports = {
            87010: make_pages(out=(3, 16), obs=OBS),
            86300: make_pages(date='08/10/2026', obs=['No violations observed at time of inspection.']),
            85100: make_pages(date='02/02/2026', obs=['Item #36', 'Section 36 (C) No thermometer. Reference 4-204-112.']),
            83100: make_pages(date='06/02/2025'),
            86350: make_pages(date='09/01/2026', address='900 W ELM ST'),
            87014: make_pages(name='CEDAR ELEMENTARY SCHOOL', address='9 OAK ST', city='CARY', zip5='60013',
                              date='12/22/2026', purpose='30 Days Full Operational'),
            87015: make_pages(name='SOME OTHER PLACE', address='11 OAK ST', date='12/23/2026'),
        }
        records, site = self.run_fetch(self.rows(), reports)
        got = {r['source_id']: r for r in records}
        # the window's graded visit and the two graded visits before it; not the
        # re-inspection, the 2025 or 2024 visits, or the namesake at another address
        self.assertEqual(sorted(got), ['phm_85100', 'phm_86300', 'phm_87010', 'phm_87014'])
        self.assertEqual(got['phm_87010']['risk_score'], 91)
        self.assertEqual(got['phm_86300']['risk_score'], 100)
        self.assertEqual(got['phm_87014']['facility_kind'], 'school')
        self.assertEqual(got['phm_87014']['city'], 'Cary')
        # the report of another place is dropped and never held; nothing else failed
        self.assertNotIn(P.PHM_SOURCE, P._FRESHNESS_HOLDS)
        self.assertNotEqual((P._GROUP_STATUS.get(P.PHM_GROUP) or ('',))[0], 'error')

    def test_a_report_that_does_not_download_holds_its_day(self):
        reports = {87010: make_pages(out=(3, 16), obs=OBS)}
        rows = [r for r in self.rows() if r['number'] in (87010, 87015)]
        records, site = self.run_fetch(rows, reports)
        self.assertEqual([r['source_id'] for r in records], ['phm_87010'])
        held = P._FRESHNESS_HOLDS[P.PHM_SOURCE]
        self.assertEqual(len(held), 1)

    def test_a_refused_search_ships_nothing_and_reports_blocked(self):
        site = FakeSite(self.rows())
        site.search = mock.Mock(side_effect=P._PhmBlocked('HTTP 403'))
        with mock.patch.object(P, '_PhmSite', return_value=site), mock.patch.object(P.time, 'sleep'):
            self.assertEqual(P.fetch_mchenry(since_date='2026-12-20'), [])
        self.assertEqual(P._GROUP_STATUS[P.PHM_GROUP][0], 'blocked')

    def test_rows_of_a_result_page(self):
        page = ('<input name="txtSearch" type="text" value="piz" id="txtSearch" />'
                '<table id="GVInspections"><tr class="PageLabel"><th scope="col">Inspection #</th></tr><tr>\n'
                '<td>87274</td><td align="left" width="45">\n <input type="submit" '
                'name="GVInspections$ctl02$BtnView" value="View" id="GVInspections_BtnView_0" class="PageButton" />\n'
                '</td><td>EXAMPLE FOODS &amp; CO</td><td>JOE&#39;S PIZZA #2</td><td>12 E MAIN STREET </td>'
                '<td>Full</td><td>12/22/2026</td><td>Sam Inspector</td>\n</tr></table>')
        rows = P._phm_rows(page)
        self.assertEqual(rows, [{'number': 87274, 'button': 'GVInspections$ctl02$BtnView',
                                 'establishment': 'EXAMPLE FOODS & CO', 'site': "JOE'S PIZZA #2",
                                 'address': '12 E MAIN STREET', 'type': 'Full', 'date': '2026-12-22'}])
        self.assertNotIn('Sam Inspector', repr(rows))
        self.assertEqual(P._phm_rows(page.replace('id="txtSearch"', '')), None)
        self.assertEqual(P._phm_rows(page.replace('12/22/2026', 'soon')), None)
        self.assertEqual(P._phm_rows('<input id="txtSearch" />'), [])


class RegistrationTest(unittest.TestCase):

    def test_scheduled_on_thursdays_and_dispatched(self):
        import os
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        wf = open(os.path.join(root, '.github', 'workflows', 'refresh-data.yml')).read()
        self.assertIn('mchenry', re.search(r'THURSDAY="([^"]*)"', wf).group(1).split())
        for other in ('SUNDAY', 'MIDWEEK'):
            self.assertNotIn('mchenry', re.search(other + r'="([^"]*)"', wf).group(1).split())
        src = open(P.__file__).read()
        self.assertIn("(('mchenry', 'mchenryil', 'crystallake'), PHM_GROUP, fetch_mchenry)", src)
        self.assertEqual(len(re.findall(r'^def fetch_mchenry\(', src, re.M)), 1)
        # the record link is the search page: said so wherever links are described
        self.assertIn(P.PHM_URL, open(os.path.join(root, 'src', 'officialLink.js')).read())


class PolicyTest(unittest.TestCase):

    def test_source_is_scored_on_its_stated_tiers(self):
        import jev_reader as jr
        self.assertEqual(jr.tier_policy(P.PHM_SOURCE), 'fixed')
        self.assertEqual(jr.score_policy(P.PHM_SOURCE, None), 'source_tiers')


if __name__ == '__main__':
    unittest.main()
