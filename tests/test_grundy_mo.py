"""Grundy County MO: Google Docs read into records (made-up places)."""
import unittest

import dinescores_pipeline as P


def _p(text):
    return f'<p class="c1"><span class="c2">{text}</span></p>'


def _row(date, vtype, critical, non):
    first = _p(date) + (_p(vtype) if vtype else '')
    return ('<tr><td class="c3">' + first + '</td><td class="c3">' + ''.join(map(_p, critical))
            + '</td><td class="c3">' + ''.join(map(_p, non)) + '</td></tr>')


def _doc(name, second, rows):
    return ('<html><body><div class="doc-content">' + _p(name) + _p(second)
            + '<table><tr><td>Date</td><td>Critical</td><td>Non-Critical</td></tr>'
            + ''.join(rows) + '</table></div></body></html>')


DOC = _doc('Example Grill', '100 East 9th Street', [
    _row('5/18/26', 'Routine', ['Ice machine is dirty. Clean.', 'Unlabeled spray bottle.',
                                'All toxics must be labelled. Corrected.'],
         ['Floor is dirty. Clean.', 'No non-critical violations noted at time of inspection.']),
    _row('6/1/26', 'Follow-up', ['All critical violations have been corrected.'], []),
    _row('7/14/2025', '', ['No critical violations noted at time of inspection.'],
         ['Vent is dirty. Clean.']),
    _row('2/26/24', 'Pre-Opening', ['No critical violations noted at time of inspection.'],
         ['This facility is approved to open.']),
    '<tr><td></td><td></td><td></td></tr>',
    _row('3/.3/25', 'Routine', [], []),
])

LIST = ('<p>Restaurants</p><a href="https://docs.google.com/document/d/e/AAA/pub">A</a>'
        '<a href="https://docs.google.com/document/d/e/AAA/pub">A again</a>'
        '<h2><span>Schools</span></h2><a href="https://docs.google.com/document/d/e/BBB/pub">B</a>')


class GrundyTest(unittest.TestCase):
    URL = 'https://docs.google.com/document/d/e/AAA/pub'

    def records(self):
        name, street, visits = P._gru_doc(DOC)
        est, why = P._gru_place(name, street, False)
        self.assertIsNone(why)
        out = [P._gru_record(est, self.URL, d, t, c, n) for d, t, c, n, _ in visits if d]
        return {r['inspection_date']: r for r in out if r}

    def test_links_and_schools(self):
        self.assertEqual(P._gru_links(LIST), [
            ('https://docs.google.com/document/d/e/AAA/pub', False),
            ('https://docs.google.com/document/d/e/BBB/pub', True)])

    def test_routine_and_untyped_only(self):
        self.assertEqual(sorted(self.records()), ['2025-03-03', '2025-07-14', '2026-05-18'])

    def test_scoring_and_joined_advice(self):
        r = self.records()['2026-05-18']
        self.assertEqual(r['risk_score'], 89)
        self.assertEqual([v[1] for v in r['violations']], ['priority', 'priority', 'core'])
        self.assertEqual(r['violations'][1][2], 'Unlabeled spray bottle. All toxics must be labelled. Corrected.')
        self.assertEqual(self.records()['2025-07-14']['risk_score'], 99)
        self.assertEqual(self.records()['2025-03-03']['risk_score'], 100)

    def test_place(self):
        est, _ = P._gru_place('Example Grill', '100 East 9th Street', False)
        self.assertEqual((est['city'], est['zip'], est['address']), ('Trenton', '64683', '100 East 9th Street'))
        est, _ = P._gru_place('Galt Corner Cafe', '', False)
        self.assertEqual((est['city'], est['zip']), ('Galt', '64641'))
        est, _ = P._gru_place('Example R-9', '', True)
        self.assertEqual(est['kind'], 'school')
        est, _ = P._gru_place('Hy-Vee Kitchen', '1 Main Street', False)
        self.assertEqual((est['name'], est['dept']), ('Hy-Vee', 'Kitchen'))

    def test_excluded(self):
        for name in ("Casey's #9", 'Dollar General (Eastgate)', 'Fastgas (Amoco', 'Washington Street'):
            self.assertIsNone(P._gru_place(name, '1 Elm Street', False)[0], name)


if __name__ == '__main__':
    unittest.main()
