"""Tests for the Suffolk County, NY fetcher (the county's yearly "Restaurant
Violations" tables on ArcGIS Online: one row per section cited, the rule's
sentence on the text's first line and the inspector's words under it). No
network: requests.get is mocked with a small organisation built here in the
tables' own shape (the 2024 table with its field names and lone \\r line
breaks, the 2025 point layer and its 'Review' table). Every place, name and
address is made up; the section numbers and law titles are the county's."""
import copy
import json
import logging
import os
import re
import sys
import time
import unittest
from datetime import datetime, timedelta
from unittest import mock
from urllib.parse import parse_qsl
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NY = ZoneInfo('America/New_York')
ALLERGY = 'NYS PHL, Ch45, Art. 13, Title 8, Section 1356'
POSTER = 'SC Admin Code, Part I, Ch. 700, Art. II, Sec. 700-9'
LATEX = 'SC Admin Code, Part II, Ch. 558, Sec. 558-3'
STRAWS = 'SC Admin Code, Part II, Ch. 700, Article III, Sec. 700-15.A'
CHOKING = 'NYS Public Health Law, Article 30, Sec. 3000-d'
COLD = '760-1333.4 - Potentially hazardous foods are to be kept at or below 41 degrees F.'


def ms(y, mo, d, hh=12, mi=0):
    """Epoch milliseconds of an Eastern wall-clock time."""
    return int(datetime(y, mo, d, hh, mi, tzinfo=NY).timestamp() * 1000)


def text(section, *paras, sep='\n'):
    """A Violation_Text: the rule's line, then the inspector's paragraphs."""
    head = f'{section} - The rule as the county prints it, which names insects, rodents and vermin.'
    return (sep * 2).join((head,) + paras)


F24 = ('FacilityID', 'FacilityName', 'Address', 'City', 'Zip', 'InspectionDate',
       'SCSanitaryCodeSection', 'ViolationText')
F25 = ('Facility_ID', 'FACILITY_NAME', 'Address', 'City', 'Zip', 'Inspection_Date',
       'SC_Sanitary_Code_Section', 'Violation_Text')

HARBOR = ('FA0000101', 'HARBORSIDE PIZZA CAFE', '12 MAIN ST', 'PATCHOGUE', '11772')
ZAZA = ('FA0000102', 'ZAZA JAPAN', '40 OCEAN AVE', 'BABYLON', '11702')
HALAL = ('FA0000103', 'THE HALAL BROTHERS', '7 DEPOT RD', 'HUNTINGTON STATION', '11746')
TRUCK = ('FA0000104', 'ROLLING TACO FOOD TRUCK', '1 HARBOR RD', 'RIVERHEAD', '11901')
SCHOOL = ('FA0000105', 'MARLOW AVENUE ES', '200 MARLOW AVE', 'SAYVILLE', '11782')
GALLEY = ('FA0000108', 'FISHERS POINT GALLEY', '3 FERRY LN', "FISHER'S ISLAND", '6390')
ANCHOR = ('FA0000109', 'BLUE ANCHOR TAVERN, INC.', '88 BAY ST', 'PORT JEFF STATION', '11776-1234')

ROWS_2024 = [
    # One visit, four rows: cold holding twice (one form item), a toilet room
    # item and a permit item, which is a note.
    HARBOR + (ms(2024, 3, 5, 14, 30), '760-1333.4',
              text('760-1333.4', '17B: CUT MELON AT 52F IN THE PREP COOLER.', '***',
                   'CORRECTIVE ACTION: MELON DISCARDED.', sep='\r')),
    HARBOR + (ms(2024, 3, 5, 14, 30), '760-1333.4',
              text('760-1333.4', '2. SLICED TOMATO AT 50F ON THE LINE.', sep='\r')),
    HARBOR + (ms(2024, 3, 5, 14, 30), '760-1353.1.a',
              text('760-1353.1.a', 'NO PAPER TOWELS AT THE STAFF TOILET ROOM HAND SINK.', sep='\r')),
    HARBOR + (ms(2024, 3, 5, 14, 30), '760-1302.1',
              text('760-1302.1', 'SEATING EXCEEDS THE NUMBER ON THE PERMIT.', sep='\r')),
    # 8:30 in the evening of New Year's Eve is already January 1 in UTC.
    HARBOR + (ms(2024, 12, 31, 20, 30), '760-1346.3.a',
              text('760-1346.3.a', 'SANITIZER IN THE THREE BAY SINK AT 0 PPM.', sep='\r')),
    ZAZA + (ms(2024, 6, 10, 11, 0), '760-1356.1',
            text('760-1356.1', 'REAR DOOR PROPPED OPEN ALLOWING THE POTENTIAL ENTRY OF VERMIN.', sep='\r')),
    HALAL + (ms(2024, 5, 1, 13, 0), '760-1341.1.b', 'NULL'),
    TRUCK + (ms(2024, 7, 4, 12, 0), '760-1333.4', text('760-1333.4', 'SALSA AT 60F.', sep='\r')),
    SCHOOL + (ms(2024, 10, 2, 10, 0), '760-1355.1',
              text('760-1355.1', 'DUMPSTER LIDS LEFT OPEN.', sep='\r')),
    # Typed with no name before the named row of the same facility.
    ('FA0000109', '', '', '', '') + (ms(2024, 2, 1, 9, 0), '760-1360.1',
                                    text('760-1360.1', 'FLOOR TILES BROKEN AT THE BAR.', sep='\r')),
    ANCHOR + (ms(2024, 2, 1, 9, 5), '760-1350.1',
              text('760-1350.1', 'NO AIR GAP AT THE ICE MACHINE DRAIN, BACKFLOW POSSIBLE.', sep='\r')),
    # Not shippable rows.
    ('', 'NOBODY', '1 NOWHERE', 'ISLIP', '11751', ms(2024, 4, 4), '760-1333.4', text('760-1333.4', 'X.')),
    ('FA0000110', 'DATELESS DINER', '2 ELM ST', 'ISLIP', '11751', None, '760-1333.4',
     text('760-1333.4', 'X.')),
    ('FA0000111', 'OLD YEAR GRILL', '5 OAK ST', 'ISLIP', '11751', ms(2023, 12, 30), '760-1333.4',
     text('760-1333.4', 'CHICKEN AT 50F.')),
]

ROWS_2025 = [
    # The same site re-typed: the visit ships under the 2024 spelling.
    ('FA0000101', 'HARBORSIDE PIZZA', '12 MAIN STREET', 'PATCHOGUE', '11772', ms(2025, 4, 2, 10, 0),
     '760-1340.6', text('760-1340.6', "FOOD MANAGER'S CERTIFICATE EXPIRED. REGISTER FOR THE COURSE AT "
                                      "631-555-0100.")),
    ('FA0000102', 'ZAZA ASIAN BISTRO', '40 OCEAN AVENUE', 'BABYLON', '11702', ms(2025, 5, 6, 12, 0),
     '760-1356.1', text('760-1356.1', 'MOUSE DROPPINGS ON THE DRY STORAGE SHELF. VERMIN ACTIVITY NOTED.')),
    # A new business at the old site: its own place.
    ('FA0000103', "NOOR'S HALAL FOOD", '7 DEPOT ROAD', 'HUNTINGTON STATION', '11746',
     ms(2025, 8, 12, 15, 0), '760-1335.3', text('760-1335.3', '14C: NO PROBE THERMOMETER ON SITE.')),
    ('FA0000106', 'PINE HOLLOW SENIOR NUTRITION', '9 PINE ST', 'MEDFORD', '11763', ms(2025, 9, 9, 11, 0),
     ALLERGY, text(ALLERGY, 'ALLERGY NOTICE NOT POSTED.')),
    ('FA0000106', 'PINE HOLLOW SENIOR NUTRITION', '9 PINE ST', 'MEDFORD', '11763', ms(2025, 9, 9, 11, 0),
     POSTER, text(POSTER, 'ALLERGEN POSTER NOT ON DISPLAY.')),
    ('FA0000106', 'PINE HOLLOW SENIOR NUTRITION', '9 PINE ST', 'MEDFORD', '11763', ms(2025, 9, 9, 11, 0),
     LATEX, text(LATEX, 'LATEX GLOVES IN USE AT THE SANDWICH STATION.')),
    # Only what is not food safety: shown, never scored.
    ('FA0000107', 'SHELTER ISLAND OYSTER HOUSE', '1 DOCK RD', 'SHELTER ISLAND', '11964',
     ms(2025, 7, 1, 16, 0), STRAWS, text(STRAWS, 'PLASTIC STRAWS HANDED OUT UNASKED.')),
    ('FA0000107', 'SHELTER ISLAND OYSTER HOUSE', '1 DOCK RD', 'SHELTER ISLAND', '11964',
     ms(2025, 7, 1, 16, 0), CHOKING, 'NULL'),
    ('FA0000108', 'FISHERS POINT GALLEY', '3 FERRY LN', "FISHER'S ISLAND", '6390', ms(2025, 6, 3, 9, 0),
     '760-1399.9', text('760-1399.9', 'SEND THE PLAN TO jane.roe@example.com BEFORE THE NEXT VISIT.')),
    ('FA0000109', 'BLUE ANCHOR TAVERN', '88 BAY STREET', 'PORT JEFFERSON STA.', '11776',
     ms(2025, 12, 30, 19, 0), '760-1333.4', text('760-1333.4', '12E: WIPING CLOTHS LEFT ON THE BAR TOP.')),
]

ROWS_REVIEW = [
    ('FA0000105', 'MARLOW AVE ELEMENTARY SCHOOL', '200 MARLOW AVENUE', 'SAYVILLE', '11782',
     ms(2025, 3, 3, 9, 30), '760-1333.4', text('760-1333.4', 'MILK AT 47F IN THE SERVING LINE COOLER.')),
]

# The 2025 layer's points, by facility; one is outside the county.
POINTS = {'FA0000101': (-73.015, 40.765), 'FA0000102': (-73.32, 40.70), 'FA0000103': (-73.41, 40.85),
          'FA0000106': (-72.98, 40.82), 'FA0000107': (-72.34, 41.07), 'FA0000108': (-72.00, 41.26),
          'FA0000109': (-74.20, 40.10)}


def table(fields, oid, rows, kind='table', name='t', page=1000, edit=1738356609259, points=None):
    feats = []
    for n, row in enumerate(rows, 1):
        feat = {'attributes': dict(zip(fields, row), **{oid: n})}
        if points is not None and row[0] in points:
            feat['geometry'] = {'x': points[row[0]][0], 'y': points[row[0]][1]}
        feats.append(feat)
    return {'kind': kind, 'name': name, 'fields': fields, 'oid': oid, 'features': feats, 'page': page,
            'edit': edit}


def county(rows24=None, rows25=None, review=None):
    """{service name: {layer id: table}} as the county publishes it."""
    return {
        'Restaurant_Violations_2023': {0: table(('FACILITY_ID',), 'ObjectId', [('FA1',)] * 3)},
        'RestaurantViolations2024': {
            0: table(F24, 'ObjectId', ROWS_2024 if rows24 is None else rows24, name='RestaurantViolations2024',
                     page=4)},
        'RestaurantViolations2025': {
            0: table(F25, 'FID', ROWS_2025 if rows25 is None else rows25, kind='layer', name='sheet1',
                     page=2000, edit=1769009822073, points=POINTS),
            1: table(F25, 'FID', ROWS_REVIEW if review is None else review, name='Review', page=2000,
                     edit=1769009822073)},
    }


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status
        self.headers = {'content-type': 'application/json'}
        self.text = json.dumps(payload)
        self.content = self.text.encode()

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise dp.requests.HTTPError(f'HTTP {self.status_code}')


def fake_get_for(org, calls, extra_services=()):
    base = re.escape(dp.SFK_SERVICES_URL)

    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        params = dict(params or {})
        calls.append({'url': url, 'params': params})
        if url == dp.SFK_SERVICES_URL:
            services = [{'name': n, 'type': 'FeatureServer'} for n in org]
            services += [{'name': 'Restaurant_Violation_Details_2016', 'type': 'FeatureServer'},
                         {'name': 'Parks', 'type': 'FeatureServer'},
                         {'name': 'RestaurantViolations2025', 'type': 'MapServer'}]
            services += list(extra_services)
            return _Resp({'currentVersion': 11.2, 'services': services})
        m = re.match(base + r'/([^/]+)/FeatureServer(?:/(\d+))?(/query)?$', url)
        if not m or m.group(1) not in org:
            return _Resp({'error': {'code': 404, 'message': 'Not found'}})
        svc = org[m.group(1)]
        if m.group(2) is None:
            return _Resp({
                'layers': [{'id': i, 'name': t['name']} for i, t in svc.items() if t['kind'] == 'layer'],
                'tables': [{'id': i, 'name': t['name']} for i, t in svc.items() if t['kind'] == 'table']})
        tbl = svc[int(m.group(2))]
        if not m.group(3):
            return _Resp({
                'name': tbl['name'], 'objectIdField': tbl['oid'], 'maxRecordCount': tbl['page'],
                'editingInfo': {'lastEditDate': tbl['edit'] + 5, 'dataLastEditDate': tbl['edit']},
                'fields': [{'name': f, 'type': 'esriFieldTypeString'} for f in tbl['fields']]
                + [{'name': tbl['oid'], 'type': 'esriFieldTypeOID'}]})
        if params.get('returnCountOnly'):
            return _Resp({'count': tbl.get('count', len(tbl['features']))})
        off, n = int(params.get('resultOffset', 0)), int(params['resultRecordCount'])
        feats = copy.deepcopy(tbl['features'][off:off + n])
        return _Resp({'features': feats, 'exceededTransferLimit': off + n < len(tbl['features'])})

    return fake_get


def run_fetch(since=None, limit=None, until=None, org=None, freshness=None, extra_services=(),
              env=None, min_rows=1):
    org = county() if org is None else org
    calls = []
    saved = dp._FRESHNESS
    dp._FRESHNESS = freshness
    environ = {k: v for k, v in os.environ.items()
               if k not in ('BACKFILL_UNTIL_DATE', 'BACKFILL_KINDS_ONLY', 'SFK_UNTIL_DATE')}
    environ.update(env or {})
    try:
        with mock.patch.object(dp.requests, 'get', side_effect=fake_get_for(org, calls, extra_services)), \
                mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, 'SFK_MIN_ROWS', min_rows), \
                mock.patch.dict(os.environ, environ, clear=True):
            records = dp.fetch_suffolk(since_date=since, limit=limit, until_date=until)
    finally:
        dp._FRESHNESS = saved
    return records, calls


def sigs(org=None):
    """Every table's signature, as a run that loaded them all records it."""
    out = {}
    for name, svc in (county() if org is None else org).items():
        m = dp.SFK_SERVICE_RE.match(name)
        if m and int(m.group(1)) >= dp.SFK_FIRST_YEAR:
            for lid, tbl in svc.items():
                out[f'{m.group(1)}/{lid}'] = f"{tbl['edit']}:{len(tbl['features'])}"
    return out


def loaded(latest='2025-12-30', tables=None):
    return {'sources': {dp.SFK_SOURCE: {'group': dp.SFK_GROUP, 'latest': latest,
                                        'tables': sigs() if tables is None else tables}}, 'groups': {}}


def by_id(records):
    return {r['source_id']: r for r in records}


def lines(rec):
    return [v[2] for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY]


def notes(rec):
    return [v[2] for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]


class SuffolkBase(unittest.TestCase):
    def setUp(self):
        self._saved = (dict(dp._GROUP_NOTES), dict(dp._GROUP_STATUS), dp._FETCH_DEADLINE, dp.log.level)
        dp._GROUP_NOTES.clear()
        dp._GROUP_STATUS.clear()
        dp._FETCH_DEADLINE = None
        dp.log.setLevel(logging.CRITICAL)

    def tearDown(self):
        dp._GROUP_NOTES.clear(); dp._GROUP_NOTES.update(self._saved[0])
        dp._GROUP_STATUS.clear(); dp._GROUP_STATUS.update(self._saved[1])
        dp._FETCH_DEADLINE = self._saved[2]
        dp.log.setLevel(self._saved[3])


class TestSuffolkRecords(SuffolkBase):
    @classmethod
    def setUpClass(cls):
        level = dp.log.level
        dp.log.setLevel(logging.CRITICAL)
        try:
            cls.records, cls.calls = run_fetch(since='2024-01-01', until='2025-12-31')
        finally:
            dp.log.setLevel(level)
        cls.recs = by_id(cls.records)

    def test_one_record_a_facility_and_eastern_day(self):
        self.assertEqual(sorted(self.recs), [
            'sfk_FA0000101_20240305', 'sfk_FA0000101_20241231', 'sfk_FA0000101_20250402',
            'sfk_FA0000102_20240610', 'sfk_FA0000102_20250506', 'sfk_FA0000103_20240501',
            'sfk_FA0000103_20250812', 'sfk_FA0000105_20241002', 'sfk_FA0000105_20250303',
            'sfk_FA0000106_20250909', 'sfk_FA0000107_20250701', 'sfk_FA0000108_20250603',
            'sfk_FA0000109_20240201', 'sfk_FA0000109_20251230'])
        self.assertEqual(len(self.records), len(self.recs))
        self.assertEqual(self.records, sorted(self.records,
                                              key=lambda r: (r['inspection_date'], r['source_id'])))

    def test_an_evening_visit_keeps_its_eastern_date(self):
        # 2025-01-01 01:30 UTC is New Year's Eve in the county.
        r = self.recs['sfk_FA0000101_20241231']
        self.assertEqual(r['inspection_date'], '2024-12-31')
        self.assertEqual(lines(r), ['SANITIZER IN THE THREE BAY SINK AT 0 PPM.'])
        self.assertEqual((r['priority_violations'], r['priority_foundation_violations'],
                          r['core_violations'], r['risk_score']), (0, 1, 0, 98))

    def test_record_shape(self):
        r = self.recs['sfk_FA0000101_20240305']
        self.assertEqual((r['name'], r['address'], r['city'], r['state'], r['zip']),
                         ('Harborside Pizza Cafe', '12 Main St', 'Patchogue', 'NY', '11772'))
        self.assertEqual(r['source'], 'Suffolk County Department of Health Services')
        self.assertIsNone(r['original_score'])
        self.assertEqual(r['inspection_type'], 'Inspection')
        self.assertEqual(r['metro'], '')
        self.assertNotIn('facility_kind', r)
        self.assertEqual(r['results'], '1 priority, 0 priority foundation, 1 core items cited')

    def test_each_form_item_counts_once_and_a_permit_item_is_a_note(self):
        r = self.recs['sfk_FA0000101_20240305']
        self.assertEqual(lines(r), [
            '17B: CUT MELON AT 52F IN THE PREP COOLER. CORRECTIVE ACTION: MELON DISCARDED.',
            'SLICED TOMATO AT 50F ON THE LINE.',
            'NO PAPER TOWELS AT THE STAFF TOILET ROOM HAND SINK.'])
        self.assertEqual([v[1] for v in r['violations'][:3]], ['priority', 'priority', 'core'])
        self.assertEqual(notes(r), ['SEATING EXCEEDS THE NUMBER ON THE PERMIT.'])
        self.assertEqual(r['violations'][3][1], dp.NOTE_TIER_ON_CITED)
        # Two cold holding rows are one form item: 100 - 5 - 1.
        self.assertEqual((r['priority_violations'], r['core_violations'], r['total_violations'],
                          r['risk_score']), (1, 1, 2, 94))

    def test_the_rules_sentence_never_ships(self):
        for r in self.records:
            for v in r['violations']:
                self.assertNotIn('The rule as the county prints it', v[2])
                self.assertNotIn('***', v[2])

    def test_a_site_retyped_keeps_its_first_spelling(self):
        for sid in ('sfk_FA0000101_20250402', 'sfk_FA0000102_20250506', 'sfk_FA0000105_20250303',
                    'sfk_FA0000109_20251230'):
            first = next(r for r in self.records if r['source_id'].startswith(sid[:13]))
            r = self.recs[sid]
            self.assertEqual((r['name'], r['address'], r['city'], r['zip']),
                             (first['name'], first['address'], first['city'], first['zip']), sid)
        self.assertEqual(self.recs['sfk_FA0000102_20250506']['name'], 'Zaza Japan')
        self.assertEqual(self.recs['sfk_FA0000102_20250506']['address'], '40 Ocean Ave')
        ids = {dp.make_restaurant_id(r['name'], r['address'], r['city'])
               for r in self.records if r['source_id'].startswith('sfk_FA0000101')}
        self.assertEqual(len(ids), 1)

    def test_a_new_business_at_the_site_is_its_own_place(self):
        old, new = self.recs['sfk_FA0000103_20240501'], self.recs['sfk_FA0000103_20250812']
        self.assertEqual((old['name'], old['address']), ('The Halal Brothers', '7 Depot Rd'))
        self.assertEqual((new['name'], new['address']), ("Noor's Halal Food", '7 Depot Road'))

    def test_a_section_with_no_words_ships_the_form_items_title(self):
        r = self.recs['sfk_FA0000103_20240501']
        self.assertEqual(lines(r), ['Hands clean and properly washed'])
        self.assertEqual((r['priority_violations'], r['risk_score']), (1, 95))

    def test_a_thermometer_under_the_cooking_item_is_the_thermometer_item(self):
        r = self.recs['sfk_FA0000103_20250812']
        self.assertEqual(lines(r), ['14C: NO PROBE THERMOMETER ON SITE.'])
        self.assertEqual((r['priority_violations'], r['core_violations'], r['risk_score']), (0, 1, 99))

    def test_an_inspectors_own_item_code_wins(self):
        # Filed under the cold holding section, coded 12E (wiping cloths).
        r = self.recs['sfk_FA0000109_20251230']
        self.assertEqual(r['violations'][0][1], 'priority')
        self.assertEqual(dp._sfk_key_tier('760-1333.4', '12E: WIPING CLOTHS')[0], ('fda', 16))
        self.assertEqual(dp._sfk_key_tier('760-1333.4', 'MILK AT 47F')[0], ('fda', 22))

    def test_an_entry_route_is_not_a_pest_seen(self):
        r = self.recs['sfk_FA0000102_20240610']
        self.assertEqual(lines(r), ['REAR DOOR PROPPED OPEN ALLOWING THE POTENTIAL ENTRY OF PESTS.'])
        self.assertEqual((r['core_violations'], r['risk_score']), (1, 99))
        seen = self.recs['sfk_FA0000102_20250506']
        self.assertEqual(lines(seen), ['MOUSE DROPPINGS ON THE DRY STORAGE SHELF. VERMIN ACTIVITY NOTED.'])

    def test_a_closing_contact_sentence_and_addresses_go(self):
        r = self.recs['sfk_FA0000101_20250402']
        self.assertEqual(lines(r), ["FOOD MANAGER'S CERTIFICATE EXPIRED."])
        self.assertEqual((r['core_violations'], r['risk_score']), (1, 99))
        g = self.recs['sfk_FA0000108_20250603']
        self.assertEqual(lines(g), ['SEND THE PLAN TO [email] BEFORE THE NEXT VISIT.'])
        for rec in self.records:
            self.assertNotIn('example.com', json.dumps(rec))
            self.assertNotIn('555-0100', json.dumps(rec))

    def test_backflow_is_priority_other_plumbing_core(self):
        r = self.recs['sfk_FA0000109_20240201']
        self.assertEqual(lines(r), ['FLOOR TILES BROKEN AT THE BAR.',
                                    'NO AIR GAP AT THE ICE MACHINE DRAIN, BACKFLOW POSSIBLE.'])
        self.assertEqual([v[1] for v in r['violations']], ['core', 'priority'])
        self.assertEqual(r['risk_score'], 94)
        self.assertEqual(dp._sfk_key_tier('760-1350.1', 'SLOW DRAIN AT THE MOP SINK.')[1], 'core')
        self.assertEqual(dp._sfk_key_tier('760-1352.2.a', None)[1], 'priority')

    def test_a_row_with_no_name_joins_its_facilitys_first_named_row(self):
        r = self.recs['sfk_FA0000109_20240201']
        self.assertEqual((r['name'], r['address'], r['city'], r['zip']),
                         ('Blue Anchor Tavern', '88 Bay St', 'Port Jefferson Station', '11776'))

    def test_allergy_and_latex_laws_are_core_items(self):
        r = self.recs['sfk_FA0000106_20250909']
        self.assertEqual(lines(r), ['ALLERGY NOTICE NOT POSTED.', 'ALLERGEN POSTER NOT ON DISPLAY.',
                                    'LATEX GLOVES IN USE AT THE SANDWICH STATION.'])
        # The state's notice and the county's poster are one item, latex another.
        self.assertEqual((r['core_violations'], r['total_violations'], r['risk_score']), (2, 2, 98))
        self.assertEqual(r['facility_kind'], 'senior')

    def test_a_visit_with_no_food_safety_item_scores_100(self):
        r = self.recs['sfk_FA0000107_20250701']
        self.assertEqual(lines(r), [])
        self.assertEqual(notes(r), ['PLASTIC STRAWS HANDED OUT UNASKED.', f'Cited under {CHOKING}'])
        self.assertEqual((r['total_violations'], r['risk_score']), (0, 100))
        self.assertTrue(r['results'].startswith('No food safety item cited'))
        self.assertEqual(r['city'], 'Shelter Island')

    def test_a_food_section_in_no_table_is_a_core_item(self):
        r = self.recs['sfk_FA0000108_20250603']
        self.assertEqual((r['core_violations'], r['risk_score']), (1, 99))
        self.assertEqual(dp._sfk_title(('sec', '760-1399.9'), '760-1399.9'), 'Sanitary Code 760-1399.9')

    def test_town_and_zip_are_tidied(self):
        g = self.recs['sfk_FA0000108_20250603']
        self.assertEqual((g['city'], g['zip']), ('Fishers Island', '06390'))
        self.assertEqual(dp._sfk_zip('11772-1234'), '11772')
        self.assertEqual(dp._sfk_zip('117'), '')
        self.assertEqual(dp._sfk_town('MT. SINAI'), 'Mount Sinai')
        self.assertEqual(dp._sfk_town('east  hampton'), 'East Hampton')
        self.assertEqual(dp._sfk_town('PORT JEFF STATION'), 'Port Jefferson Station')

    def test_schools_ship_tagged_and_a_truck_does_not(self):
        s = self.recs['sfk_FA0000105_20241002']
        self.assertEqual((s['name'], s['facility_kind']), ('Marlow Avenue Es', 'school'))
        self.assertEqual(self.recs['sfk_FA0000105_20250303']['facility_kind'], 'school')
        self.assertFalse(any('FA0000104' in sid for sid in self.recs))
        self.assertFalse(any('FA0000110' in sid or 'FA0000111' in sid for sid in self.recs))

    def test_the_pin_is_the_2025_layers_and_one_outside_the_county_goes(self):
        r = self.recs['sfk_FA0000101_20240305']
        self.assertEqual((r['latitude'], r['longitude']), (40.765, -73.015))
        island = self.recs['sfk_FA0000108_20250603']
        self.assertEqual((island['latitude'], island['longitude']), (41.26, -72.0))
        for sid in ('sfk_FA0000109_20240201', 'sfk_FA0000105_20241002'):
            self.assertIsNone(self.recs[sid]['latitude'], sid)
            self.assertIsNone(self.recs[sid]['longitude'], sid)

    def test_the_record_link_opens_the_visits_rows(self):
        r = self.recs['sfk_FA0000101_20241231']
        self.assertTrue(r['source_url'].startswith(
            dp.SFK_SERVICES_URL + '/RestaurantViolations2024/FeatureServer/0/query?'))
        q = dict(parse_qsl(r['source_url'].split('?', 1)[1]))
        self.assertEqual(q['f'], 'html')
        self.assertEqual(q['where'], "FacilityID = 'FA0000101' AND InspectionDate >= TIMESTAMP "
                                     "'2025-01-01 01:30:00' AND InspectionDate <= TIMESTAMP "
                                     "'2025-01-01 01:30:00'")
        later = self.recs['sfk_FA0000106_20250909']
        self.assertIn('/RestaurantViolations2025/FeatureServer/0/query?', later['source_url'])
        self.assertIn('Facility_ID', later['source_url'])
        review = self.recs['sfk_FA0000105_20250303']
        self.assertIn('/RestaurantViolations2025/FeatureServer/1/query?', review['source_url'])

    def test_every_table_is_read_whole_in_pages(self):
        pages = [c for c in self.calls if c['url'].endswith('RestaurantViolations2024/FeatureServer/0/query')
                 and 'resultOffset' in c['params']]
        self.assertEqual([int(c['params']['resultOffset']) for c in pages], [0, 4, 8, 12])
        self.assertEqual(pages[0]['params']['orderByFields'], 'ObjectId')
        self.assertEqual(pages[0]['params']['outSR'], '4326')
        self.assertFalse(any('2023' in c['url'] or '2016' in c['url'] for c in self.calls))
        self.assertTrue(any(c['url'].endswith('RestaurantViolations2025/FeatureServer/1/query')
                            for c in self.calls))


class TestSuffolkText(unittest.TestCase):
    def test_paragraphs(self):
        paras, known = dp._sfk_paragraphs(
            COLD + '\n\n17B: CUT MELON AT 52F\nIN THE PREP COOLER.\n\n***\n\nCORRECTIVE ACTIONS: DISCARDED.'
                   '\n\n2) SLICED TOMATO AT 50F.', '760-1333.4')
        self.assertTrue(known)
        self.assertEqual(paras, ['17B: CUT MELON AT 52F IN THE PREP COOLER. CORRECTIVE ACTIONS: DISCARDED.',
                                 'SLICED TOMATO AT 50F.'])

    def test_lone_carriage_returns_break_lines(self):
        paras, known = dp._sfk_paragraphs(COLD + '\r\rEGGS AT 55F.\rON THE COUNTER.', '760-1333.4')
        self.assertEqual((paras, known), (['EGGS AT 55F. ON THE COUNTER.'], True))

    def test_no_words(self):
        self.assertEqual(dp._sfk_paragraphs('NULL', '760-1333.4'), ([], True))
        self.assertEqual(dp._sfk_paragraphs('', '760-1333.4'), ([], True))
        self.assertEqual(dp._sfk_paragraphs(None, '760-1333.4'), ([], True))
        self.assertEqual(dp._sfk_paragraphs(COLD, '760-1333.4'), ([], True))

    def test_a_text_that_does_not_start_with_its_section_keeps_every_line(self):
        paras, known = dp._sfk_paragraphs('SOUP AT 100F.\n\nRICE AT 90F.', '760-1333.4')
        self.assertEqual((paras, known), (['SOUP AT 100F.', 'RICE AT 90F.'], False))

    def test_an_item_code_is_not_a_list_number(self):
        self.assertEqual(dp._sfk_paragraphs(COLD + '\n\n17B: MILK AT 50F.', '760-1333.4')[0],
                         ['17B: MILK AT 50F.'])
        self.assertEqual(dp._sfk_paragraphs(COLD + '\n\n1. MILK AT 50F.', '760-1333.4')[0], ['MILK AT 50F.'])
        self.assertEqual(dp._sfk_paragraphs(COLD + '\n\n2 COOLERS AT 50F.', '760-1333.4')[0],
                         ['2 COOLERS AT 50F.'])

    def test_vermin_becomes_pests_only_inside_a_route_clause(self):
        shown = dp._sfk_shown
        self.assertEqual(shown('Gap under the door could allow vermin to enter.'),
                         'Gap under the door could allow pests to enter.')
        self.assertEqual(shown('CLUTTER IS A HARBORAGE OF VERMIN.'), 'CLUTTER IS A HARBORAGE OF PESTS.')
        self.assertEqual(shown('OPEN TRASH IS A SOURCE FOR VERMIN.'), 'OPEN TRASH IS A SOURCE FOR PESTS.')
        self.assertEqual(shown('VERMIN DROPPINGS ON THE SHELF.'), 'VERMIN DROPPINGS ON THE SHELF.')
        self.assertEqual(shown('LIVE VERMIN IN THE BASEMENT.'), 'LIVE VERMIN IN THE BASEMENT.')

    def test_a_contact_sentence_is_cut_only_after_a_finding(self):
        shown = dp._sfk_shown
        self.assertEqual(shown('No certified manager. Call 631-555-0100 to register.'), 'No certified manager.')
        self.assertEqual(shown('Call 631-555-0100 to register'), 'Call [phone] to register')

    def test_dates(self):
        self.assertEqual(dp._sfk_ts(1767213900000), 1767213900000)
        self.assertEqual(dp._sfk_ts('1767213900000'), 1767213900000)
        self.assertIsNone(dp._sfk_ts('12/31/2025'))
        self.assertIsNone(dp._sfk_ts(None))
        self.assertIsNone(dp._sfk_ts(True))
        self.assertEqual(dp._us_eastern_date(1767213900000), '2025-12-31')
        self.assertEqual(dp._us_eastern_date(ms(2025, 7, 4, 23, 59)), '2025-07-04')


class TestSuffolkTiers(unittest.TestCase):
    def test_every_section_belongs_to_one_county_item(self):
        seen = [s for secs in dp.SFK_ITEM_SECTIONS.values() for s in secs.split()]
        self.assertEqual(len(seen), len(set(seen)))
        self.assertEqual(len(dp.SFK_SECTION_ITEM), 162)
        for section, item in dp.SFK_SECTION_ITEM.items():
            self.assertTrue(dp.SFK_FOOD_SECTION_RE.match(section), section)
            if item < 53:
                self.assertIn(item, dp.SFK_FDA, section)

    def test_every_fda_item_has_a_tier_and_a_title(self):
        for item, fda in dp.SFK_FDA.items():
            self.assertTrue(dp.CO_ITEM_TIERS.get(fda) or dp.FDA_FORM_EXTRA_TIERS.get(fda)
                            or dp.SFK_FDA_TIER.get(fda) or fda == 51, (item, fda))
            self.assertTrue(dp.ACR_FDA17_TITLES.get(fda), (item, fda))

    def test_permit_and_posting_items_and_other_laws_never_score(self):
        for section in ('760-1302.1', '760-1340.8', '760-1303.1', '760-1312', STRAWS, CHOKING,
                        'NYS PHL, Article 13E, Sec. 1399-o', '760-218.2'):
            self.assertEqual(dp._sfk_key_tier(section, 'WORDS'), (None, None), section)
            self.assertEqual(dp._sfk_key_tier(section, None), (None, None), section)

    def test_tiers(self):
        tier = lambda s, p=None: dp._sfk_key_tier(s, p)
        self.assertEqual(tier('760-1333.4'), (('fda', 22), 'priority'))
        self.assertEqual(tier('760-1346.1'), (('fda', 16), 'priority'))
        self.assertEqual(tier('760-1346.3.a'), (('fda', 16), 'priority_foundation'))
        self.assertEqual(tier('760-1337.3'), (('fda', 28), 'priority_foundation'))
        self.assertEqual(tier('760-1356.1'), (('fda', 38), 'core'))
        self.assertEqual(tier('760-1353.1.a'), (('fda', 53), 'core'))
        self.assertEqual(tier('760-1340.6'), (('fda', 2), 'core'))
        self.assertEqual(tier('760-1341.1.b'), (('fda', 8), 'priority'))
        self.assertEqual(tier('760-1315.c'), (('fda', 13), 'priority_foundation'))
        self.assertEqual(tier(ALLERGY), (('law', 'allergy'), 'core'))
        self.assertEqual(tier(POSTER), (('law', 'allergy'), 'core'))
        self.assertEqual(tier(LATEX), (('law', 'latex'), 'core'))
        # An inspector's code for the county's returned-food item: no shared
        # table gives the FDA item a tier, the Food Code's is priority.
        self.assertEqual(tier('760-1333.4', '13A: BREAD BASKET SERVED AGAIN.'), (('fda', 17), 'priority'))

    def test_the_pest_items_title_is_registered_wording(self):
        title = dp._sfk_title(('fda', 38), '760-1356.1')
        self.assertEqual(title, 'Insects, rodents, and animals not present')
        self.assertEqual(jev_reader.cited_pest_item(title), 'pests_unspecified')

    def test_jev_never_moves_these_tiers(self):
        self.assertIn(dp.SFK_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.SFK_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


class TestSuffolkNames(unittest.TestCase):
    def test_one_business_under_two_spellings(self):
        same = dp._sfk_same_business
        self.assertTrue(same('HARBORSIDE PIZZA CAFE', 'HARBORSIDE PIZZA', 'PATCHOGUE'))
        self.assertTrue(same('THE GOLDEN WOK', 'GOLDEN WOK', 'ISLIP'))
        self.assertTrue(same('GOLDEN WOK', 'GOLDEN WOK KITCHEN II', 'ISLIP'))
        self.assertTrue(same('ZAZA JAPAN', 'ZAZA ASIAN BISTRO', 'BABYLON'))
        self.assertTrue(same('MARLOW AVENUE ES', 'MARLOW AVE ELEMENTARY SCHOOL', 'SAYVILLE'))

    def test_two_businesses_at_one_site(self):
        same = dp._sfk_same_business
        self.assertFalse(same('THE HALAL BROTHERS', "NOOR'S HALAL FOOD", 'BABYLON'))
        self.assertFalse(same('BLUE ANCHOR TAVERN', 'HARBORSIDE PIZZA CAFE', 'PATCHOGUE'))
        # The town's name and 'deli' are every other place's too.
        self.assertFalse(same('PATCHOGUE DELI', 'PATCHOGUE BAGELS', 'PATCHOGUE'))
        self.assertFalse(same('', 'HARBORSIDE PIZZA', 'PATCHOGUE'))

    def test_what_ships_by_name(self):
        ship = lambda n: dp._sfk_name(n)
        self.assertEqual(ship('HARBORSIDE PIZZA CAFE'), ('Harborside Pizza Cafe', '', ''))
        self.assertEqual(ship('BLUE ANCHOR TAVERN, INC.')[0], 'Blue Anchor Tavern')
        for name in ('SHELTER ISLAND OYSTER HOUSE', 'THE HALFWAY HOUSE AT CEDAR LINKS',
                     'BAYSIDE CATERING HALL', 'OASIS JUICE BAR @ IRON TIDE FITNESS', 'CANTEEN',
                     'SALTY DOG @ CEDAR LINKS STATE PARK'):
            self.assertEqual(ship(name)[1:], ('', ''), name)
        for name in ('ROLLING TACO FOOD TRUCK', 'BAYSIDE CATERING', 'IRON TIDE FITNESS',
                     'TOWN OF RIVERTON', 'CEDAR LINKS STATE PARK', 'CAMP CEDAR LINKS',
                     'RIVERTON SOUP KITCHEN', 'GREENLEAF INN & SUITES'):
            self.assertTrue(ship(name)[2], name)
        self.assertEqual(ship('')[2], 'no name')

    def test_kinds(self):
        kind = lambda n: dp._sfk_name(n)[1]
        self.assertEqual(kind('MARLOW AVENUE ES'), 'school')
        self.assertEqual(kind('WESTFIELD MIDDLE SCHOO'), 'school')
        self.assertEqual(kind('COLD HARBOR H.S.'), 'school')
        self.assertEqual(kind('LITTLE SPROUTS DAY CARE'), 'childcare')
        self.assertEqual(kind('PINE HOLLOW SENIOR NUTRITION'), 'senior')
        self.assertEqual(kind('ST. BRIDE HOSPITAL'), 'hospital')
        self.assertEqual(kind('HARBORSIDE PIZZA CAFE'), '')


class TestSuffolkRuns(SuffolkBase):
    def week_ago(self):
        return (datetime.now() - timedelta(days=8)).strftime('%Y-%m-%d')

    def test_a_weekly_run_never_loads_a_table(self):
        fresh = {'sources': {}, 'groups': {}}
        records, calls = run_fetch(since=self.week_ago(), freshness=fresh)
        self.assertEqual(records, [])
        status, detail = dp._GROUP_STATUS[dp.SFK_GROUP]
        self.assertEqual(status, 'error')
        self.assertIn('table 2024/0 (14 rows) is not loaded', detail)
        self.assertIn('cities=suffolk, since_date=2024-01-01, until_date=2024-12-31', detail)
        self.assertIn('since_date=2025-01-01, until_date=2025-12-31', detail)
        # Metadata only: no page of rows was asked for.
        self.assertFalse(any('resultOffset' in c['params'] for c in calls))
        self.assertEqual(fresh['sources'], {})

    def test_a_weekly_run_with_every_table_loaded_and_unchanged_is_quiet(self):
        fresh = loaded()
        records, calls = run_fetch(since='2025-12-29', freshness=fresh)
        self.assertEqual(records, [])
        self.assertNotIn(dp.SFK_GROUP, dp._GROUP_STATUS)
        self.assertIn('one table a year', dp._GROUP_NOTES[dp.SFK_GROUP])
        self.assertIn('2025-12-30', dp._GROUP_NOTES[dp.SFK_GROUP])
        self.assertFalse(any('resultOffset' in c['params'] for c in calls))
        self.assertEqual(len(calls), 9)
        self.assertEqual(fresh['sources'][dp.SFK_SOURCE]['tables'], sigs())

    def test_an_edited_table_ships_its_visits_again(self):
        org = county()
        org['RestaurantViolations2025'][1]['edit'] += 1000
        fresh = loaded()
        records, _ = run_fetch(since='2025-12-29', freshness=fresh, org=org)
        self.assertEqual([r['source_id'] for r in records], ['sfk_FA0000105_20250303'])
        # Under the name the 2024 table gave the school.
        self.assertEqual(records[0]['name'], 'Marlow Avenue Es')
        self.assertNotIn(dp.SFK_GROUP, dp._GROUP_STATUS)
        self.assertEqual(fresh['sources'][dp.SFK_SOURCE]['tables'], sigs(org))

    def test_a_new_years_table_is_reported_not_loaded(self):
        org = county()
        org['Restaurant_Violations_2026'] = {0: table(F25, 'FID', [
            ('FA0000101', 'HARBORSIDE PIZZA', '12 MAIN ST', 'PATCHOGUE', '11772', ms(2026, 2, 2), '760-1333.4',
             text('760-1333.4', 'SOUP AT 100F.'))], name='sheet1')}
        fresh = loaded()
        records, _ = run_fetch(since='2025-12-29', freshness=fresh, org=org)
        self.assertEqual(records, [])
        status, detail = dp._GROUP_STATUS[dp.SFK_GROUP]
        self.assertEqual(status, 'error')
        self.assertIn('table 2026/0 (1 rows) is not loaded', detail)
        self.assertIn('since_date=2026-01-01, until_date=2026-12-31', detail)
        self.assertNotIn('2026/0', fresh['sources'][dp.SFK_SOURCE]['tables'])

    def test_a_years_chunk_loads_that_years_table_only(self):
        fresh = {'sources': {}, 'groups': {}}
        records, _ = run_fetch(since='2024-01-01', until='2024-12-31', freshness=fresh)
        self.assertEqual(len(records), 6)
        self.assertTrue(all('2024-01-01' <= r['inspection_date'] <= '2024-12-31' for r in records))
        self.assertEqual(fresh['sources'][dp.SFK_SOURCE]['tables'], {'2024/0': sigs()['2024/0']})
        self.assertEqual(fresh['sources'][dp.SFK_SOURCE]['group'], dp.SFK_GROUP)
        self.assertNotIn(dp.SFK_GROUP, dp._GROUP_STATUS)
        # The next year's chunk: the 2024 rows are read again, for the names.
        records, _ = run_fetch(since='2025-01-01', until='2025-12-31', freshness=fresh)
        self.assertEqual(len(records), 8)
        self.assertEqual(fresh['sources'][dp.SFK_SOURCE]['tables'], sigs())
        self.assertEqual(by_id(records)['sfk_FA0000101_20250402']['name'], 'Harborside Pizza Cafe')

    def test_the_audits_window_is_a_full_read(self):
        records, _ = run_fetch(since='2025-08-01', env={'BACKFILL_UNTIL_DATE': '2025-12-31'},
                               freshness=loaded())
        self.assertEqual(sorted(by_id(records)), ['sfk_FA0000103_20250812', 'sfk_FA0000106_20250909',
                                                  'sfk_FA0000109_20251230'])

    def test_half_a_year_does_not_mark_its_table_loaded(self):
        fresh = {'sources': {}, 'groups': {}}
        run_fetch(since='2025-07-01', until='2025-12-31', freshness=fresh)
        self.assertEqual(fresh['sources'][dp.SFK_SOURCE]['tables'], {})

    def test_a_since_date_well_before_the_latest_is_a_load(self):
        fresh = loaded(tables={})
        records, _ = run_fetch(since='2024-01-01', freshness=fresh)
        self.assertEqual(len(records), 14)
        self.assertEqual(fresh['sources'][dp.SFK_SOURCE]['tables'], sigs())
        self.assertIn('newest inspection 2025-12-30', dp._GROUP_NOTES[dp.SFK_GROUP])

    def test_a_test_run_takes_the_newest_and_marks_nothing(self):
        fresh = {'sources': {}, 'groups': {}}
        records, _ = run_fetch(limit=3, freshness=fresh)
        self.assertEqual([r['source_id'] for r in records],
                         ['sfk_FA0000103_20250812', 'sfk_FA0000106_20250909', 'sfk_FA0000109_20251230'])
        self.assertEqual(fresh['sources'], {})

    def test_a_kinds_only_chunk_ships_the_kitchens_and_marks_nothing(self):
        fresh = {'sources': {}, 'groups': {}}
        records, _ = run_fetch(since='2024-01-01', freshness=fresh,
                               env={'BACKFILL_UNTIL_DATE': '2025-12-31', 'BACKFILL_KINDS_ONLY': '1'})
        self.assertEqual(sorted(by_id(records)), ['sfk_FA0000105_20241002', 'sfk_FA0000105_20250303',
                                                  'sfk_FA0000106_20250909'])
        self.assertEqual(fresh['sources'], {})

    def test_the_deadline_cuts_the_read_and_ships_nothing(self):
        dp._FETCH_DEADLINE = time.time() - 1
        fresh = {'sources': {}, 'groups': {}}
        records, _ = run_fetch(since='2024-01-01', until='2025-12-31', freshness=fresh)
        self.assertEqual(records, [])
        self.assertEqual(dp._GROUP_STATUS[dp.SFK_GROUP][0], 'skipped')
        self.assertEqual(fresh['sources'], {})

    def test_a_service_name_the_reader_does_not_know_is_reported(self):
        records, _ = run_fetch(since='2024-01-01', until='2025-12-31',
                               extra_services=[{'name': 'RestaurantViolationsDraft', 'type': 'FeatureServer'}])
        self.assertEqual(len(records), 14)
        status, detail = dp._GROUP_STATUS[dp.SFK_GROUP]
        self.assertEqual(status, 'error')
        self.assertIn('RestaurantViolationsDraft', detail)


class TestSuffolkGuards(SuffolkBase):
    def fails(self, pattern, **kw):
        with self.assertRaisesRegex(RuntimeError, pattern):
            run_fetch(since='2024-01-01', until='2025-12-31', **kw)

    def test_the_first_year_must_be_there(self):
        org = county()
        del org['RestaurantViolations2024']
        self.fails('no 2024 service', org=org)

    def test_a_missing_year_stops_the_fetch(self):
        org = county()
        org['RestaurantViolations2027'] = org.pop('RestaurantViolations2025')
        self.fails('a year is missing', org=org)

    def test_two_services_for_one_year_stop_the_fetch(self):
        org = county()
        org['Restaurant_Violations_2025'] = copy.deepcopy(org['RestaurantViolations2025'])
        self.fails('two services for 2025', org=org)

    def test_a_short_table_stops_the_fetch(self):
        self.fails('under 50', min_rows=50)

    def test_a_table_without_a_field_stops_the_fetch(self):
        org = county()
        org['RestaurantViolations2025'][1]['fields'] = F25[:-1]
        self.fails(r"lacks \['violationtext'\]", org=org)

    def test_a_read_short_of_the_count_stops_the_fetch(self):
        org = county()
        org['RestaurantViolations2025'][0]['count'] = 99
        self.fails('read 10 rows of 99', org=org)

    def test_a_changed_text_layout_stops_the_fetch(self):
        rows = [r[:7] + (r[7].split(' - ', 1)[-1],) for r in ROWS_2025]
        with mock.patch.object(dp, 'SFK_HEAD_UNREAD_MIN', 3):
            self.fails('do not start with their section', org=county(rows25=rows))

    def test_a_few_odd_rows_do_not(self):
        rows = [ROWS_2025[0][:7] + ('COOLER AT 50F.',)] + ROWS_2025[1:]
        records, _ = run_fetch(since='2024-01-01', until='2025-12-31', org=county(rows25=rows))
        self.assertEqual(lines(by_id(records)['sfk_FA0000101_20250402']), ['COOLER AT 50F.'])

    def test_an_error_payload_stops_the_fetch(self):
        org = county()
        calls = []
        inner = fake_get_for(org, calls)

        def fake(url, params=None, **kw):
            if url.endswith('/RestaurantViolations2025/FeatureServer'):
                return _Resp({'error': {'code': 499, 'message': 'Token Required'}})
            return inner(url, params=params, **kw)

        with mock.patch.object(dp.requests, 'get', side_effect=fake), mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, 'SFK_MIN_ROWS', 1):
            with self.assertRaisesRegex(RuntimeError, 'unexpected answer'):
                dp.fetch_suffolk(since_date='2024-01-01', until_date='2025-12-31')


class TestSuffolkWiring(unittest.TestCase):
    def test_the_sunday_list_names_the_slug(self):
        with open(os.path.join(REPO, '.github', 'workflows', 'refresh-data.yml'), encoding='utf-8') as fh:
            workflow = fh.read()
        sunday = re.search(r'SUNDAY="([^"]+)"', workflow).group(1).split()
        self.assertIn('suffolk', sunday)

    def test_main_dispatches_the_slugs(self):
        with open(os.path.join(REPO, 'dinescores_pipeline.py'), encoding='utf-8') as fh:
            source = fh.read()
        self.assertIn("(('suffolk', 'suffolkny', 'longisland'), SFK_GROUP, fetch_suffolk)", source)

    def test_the_audit_reads_the_countys_dates_and_text_field(self):
        with open(os.path.join(REPO, 'data', 'qa', 'allowlist.json'), encoding='utf-8') as fh:
            allow = json.load(fh)
        self.assertTrue(any(re.match(e['field'], 'Violation_Text') and re.match(e['field'], 'ViolationText')
                            for e in allow['fields']['suffolk']))
        dated = allow['dates']['suffolk'][0]
        self.assertEqual(dated['zone'], 'America/New_York')
        for name in ('Inspection_Date', 'InspectionDate'):
            self.assertTrue(re.match(dated['field'], name), name)


if __name__ == '__main__':
    unittest.main()
