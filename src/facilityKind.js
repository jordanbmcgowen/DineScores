// What kind of place an inspected kitchen is, when it is not a restaurant:
// a school's, a child care centre's, a hospital's, a care home's or a senior
// meal site's. They ship since 2026-12-09 ("schools and hospitals shouldn't
// be left out") and are graded like any restaurant; the card says what they
// are so a school cafeteria never reads as a restaurant.
//
// A record carries the pipeline's answer in `k` (from the agency's permit type
// where it has one); records written before then are read from the name with
// the same rules. MIRRORS institution_kind in dinescores_pipeline.py: change
// both together (tests/fixtures/facility_kinds.json, node
// tests/test_facility_kind.mjs, python3 -m unittest tests.test_facility_kind).
// No lookbehind: Safari before 16.4 rejects the whole bundle over one.

export const FACILITY_KINDS = {
  school: 'School',
  childcare: 'Child care',
  hospital: 'Hospital',
  care: 'Care home',
  senior: 'Senior center',
};

const NOISE = /\b(?:old|ol'?|cooking|culinary|driving|barber|beauty|dance|art|music|surf|ski|swim|flight|bartending|sunday|bible|charm|golf|tennis|karate|yoga)[\s-]+schools?\b|\bschool\s*house\b|\bschool\s+of\s+rock\b|\bcar\s+care\b|\bpet\s+care\b|\bdog\s+day\s*care\b|\bdoggy\b/gi;
const PATTERNS = [
  ['hospital', /\b(?:hospitals?|medical cent(?:er|re)s?|medical ctr|med(?:ical)?\.? ctr|regional medical|va medical|psychiatric|behavioral (?:health|hospital)|infirmary)\b/i],
  ['care', /\b(?:adult (?:day|family care|foster)|adult day ?care)\b/i],
  ['childcare', /\b(?:day ?cares?|child ?care|childcare|child (?:dev(?:elopment)?|cent(?:er|re)|care center)|children'?s (?:cent(?:er|re)|development|house|academy|learning|services|world|village|corner)|pre-?schools?|pre-?k|head ?start|montessori|kinder ?care|kindercare|kiddie academy|kids'? r kids|early (?:childhood|learning|education|head ?start)|learning (?:cent(?:er|re)|academy|tree)|nursery school|goddard school|primrose school|la petite academy|tutor time|after ?school|infant care)\b/i],
  ['care', /\b(?:nursing|assisted living|memory care|skilled nursing|rehabilitation (?:cent(?:er|re)|and nursing|& nursing)|rehab (?:cent(?:er|re)|and nursing|& nursing)|(?:and|&) rehab(?:ilitation)?|(?:health|care|living) ?& ?rehab(?:ilitation)?|retirement (?:community|home|village|cent(?:er|re)|residence|living)|senior living|hospice|long[- ]term care|convalescent|health ?care cent(?:er|re)|care cent(?:er|re)|supportive living|residential (?:care|treatment)|personal care home|life care|continuing care|care home|rest home)\b/i],
  ['senior', /\b(?:senior (?:cent(?:er|re)|citizens?|nutrition|services|meals?|dining|cafe|site|activity|community cent(?:er|re))|seniors? cent(?:er|re)|(?:council|commission|office|agency) on aging|meals on wheels|golden diners?|congregate meals?|nutrition site)\b/i],
  ['school', /\b(?:schools?|elementary|elem|middle school|high school|junior high|jr\.? high|sr\.? high|intermediate school|school district|public schools|charter (?:school|academy)|(?:christian|classical|catholic|preparatory|prep|magnet|stem|steam|charter|leadership|military|scholars?|collegiate) academy|academy of (?:the|st\.?|saint|our|holy)|k-(?:5|6|8|12)|[a-z]{0,5}usd(?: ?#? ?\d+)?)\b/i],
];
const TX_ISD = /\b(?:[a-z]{1,6}isd|[a-z]+\s+c?isd)\b/i;

/** 'school' | 'childcare' | 'hospital' | 'care' | 'senior' | '' from a name. */
export function kindFromName(name, state) {
  const text = String(name || '').replace(NOISE, ' ');
  if (!text.trim()) return '';
  for (const [kind, rx] of PATTERNS) {
    if (rx.test(text)) return kind;
  }
  if (String(state || '').trim().toUpperCase() === 'TX' && TX_ISD.test(text)) return 'school';
  return '';
}

/** A compact record's kind: its own `k`, else read from its name. */
export function facilityKind(r) {
  if (!r) return '';
  if (r.k && FACILITY_KINDS[r.k]) return r.k;
  return kindFromName(r.n, r.s);
}

/** The label the card shows ('School', 'Hospital' ...), '' for a restaurant. */
export function facilityKindLabel(r) {
  const kind = facilityKind(r);
  return kind ? FACILITY_KINDS[kind] : '';
}
