/**
 * The problem types the food safety insights count, in public words: what
 * each one is, what fixes it, and what people call it when they ask.
 *
 * scripts/food_safety_problems.py sorts the cited lines into these codes and
 * tests/test_food_safety_insights.py holds the two lists together. Brand
 * book words: "finding", "cited for", never the department's own word for it.
 *
 * `risk` marks what the FDA counts among the five risk factors behind most
 * foodborne illness: poor personal hygiene, wrong holding time and
 * temperature, contaminated equipment and food, undercooking, and food from
 * unsafe sources. The rest wear a kitchen down and invite those.
 */
export const AREAS = {
  temperature: { label: 'Food temperatures', aliases: 'temperatures temps time and temperature cold holding refrigeration' },
  contamination: { label: 'Clean surfaces and food protection', aliases: 'cleanliness cleaning cross contamination dirty equipment cross-contamination' },
  hygiene: { label: 'Handwashing and staff hygiene', aliases: 'employee hygiene personal hygiene hand washing handwashing hand hygiene' },
  pests: { label: 'Pests', aliases: 'pest control bugs infestation insects vermin' },
  maintenance: { label: 'Building and equipment upkeep', aliases: 'repairs upkeep facilities facility maintenance building equipment maintenance physical facilities' },
  records: { label: 'Training, labels and paperwork', aliases: 'paperwork training certification records' },
};

const P = (area, label, fix, aliases = '', risk = false) => ({ area, label, fix, aliases, risk });

export const PROBLEMS = {
  holding_temps: P('temperature', 'Cold food not kept cold, or hot food not kept hot',
    'Check and log food temperatures every shift: 41°F or colder, 135°F or hotter. Service any cooler that cannot hold 41°F and stop overfilling prep-top pans.',
    'holding temperature cold holding hot holding refrigeration temperature control', true),
  cooling: P('temperature', 'Cooked food cooled too slowly',
    'Cool from 135°F to 70°F within 2 hours and to 41°F within 6, in shallow uncovered pans or an ice bath, and log it.', 'cool down', true),
  cooking_reheating: P('temperature', 'Food not cooked or reheated hot enough',
    'Probe every batch: 165°F for poultry and reheated food, 155°F for ground meat.', 'undercooked cooking temperature reheating', true),
  thawing: P('temperature', 'Food thawed the wrong way',
    'Thaw in the cooler, under cold running water or as part of cooking, never on the counter.', 'defrosting', true),
  date_marking: P('temperature', 'Prepared food not dated, or kept past its date',
    'Label prepared food with its date when it is made and discard it after 7 days.', 'date marking dates undated food', true),
  thermometers: P('temperature', 'Thermometers missing or not accurate',
    'Put a working thermometer in every cooler and a calibrated probe at every station.', 'thermometer'),
  food_contact_surfaces: P('contamination', 'Dirty surfaces that touch food (slicers, cutting boards, utensils)',
    'Wash, rinse and sanitize slicers, can openers, boards and utensils on a posted schedule, at least every 4 hours in use, and replace boards too scored to clean.',
    'food contact surfaces dirty equipment cutting boards slicer', true),
  sanitizing: P('contamination', 'Sanitizer or dishwashing not doing its job',
    'Test sanitizer strength with strips at the start of every shift, for the dish machine and the wiping-cloth buckets, and call for service when it reads low.',
    'sanitizer dishwasher dish machine test strips wiping cloths', true),
  food_protection: P('contamination', 'Food left open to contamination (uncovered, on the floor, raw above ready to eat)',
    'Store raw meat below ready-to-eat food, cover and lift all food 6 inches off the floor.', 'cross contamination raw meat storage uncovered food', true),
  ice_machine: P('contamination', 'Dirty ice machine or soda nozzles',
    'Deep clean the ice machine on the maker\'s schedule and soak soda nozzles nightly.', 'ice machine ice maker soda nozzles mold'),
  utensil_storage: P('contamination', 'Utensils and single-use items stored where they get dirty',
    'Keep scoops with handles out of the food, air dry dishes and store cups and utensils covered or inverted.', 'scoops utensils single use'),
  food_condition: P('contamination', 'Spoiled, damaged or expired food, or food from an unapproved source',
    'Check deliveries and shelves daily, pull dented cans and out-of-date food, and buy from approved suppliers.', 'spoiled food dented cans expired food unapproved source', true),
  chemicals: P('contamination', 'Chemicals stored near food or not labeled',
    'Store chemicals below and away from food, and label every spray bottle.', 'toxic cleaning products spray bottles'),
  hand_sinks: P('hygiene', 'Hand sinks blocked, or out of soap or towels',
    'Keep every hand sink clear and used for hands alone, and check soap, towels and hot water at opening.', 'handwashing sink soap paper towels', true),
  handwashing: P('hygiene', 'Staff not washing hands when they should',
    'Have the shift lead watch for handwashing at the moments that matter: after raw meat, between tasks, before gloves.', 'hand washing wash hands', true),
  bare_hands: P('hygiene', 'Bare hands on ready-to-eat food, or gloves used wrongly',
    'Use tongs, tissue or fresh gloves for ready-to-eat food and change gloves between tasks.', 'gloves bare hand contact', true),
  employee_practices: P('hygiene', 'Staff drinks, hair or belongings in food areas',
    'Give staff a set place for drinks, phones and bags away from food, and require hair restraints on the line.', 'hair nets hairnets employee drinks personal items'),
  employee_illness: P('hygiene', 'No sick-worker policy or vomit cleanup plan',
    'Post a written sick-worker policy, have staff sign it, and keep a vomit cleanup kit and plan on site.', 'sick employees illness policy vomit', true),
  rodents: P('pests', 'Rats, mice or droppings',
    'Bring in pest control now, seal every gap over a quarter inch, and clear food and clutter from walls and floors.', 'rats mice mouse rat rodent droppings'),
  roaches: P('pests', 'Roaches',
    'Bring in pest control now, dry out leaks, and deep clean behind and under equipment.', 'cockroach cockroaches roach'),
  flies: P('pests', 'Flies',
    'Clean floor drains and soda lines, empty trash often and keep doors shut or screened.', 'fly fruit flies gnats drain flies'),
  other_pests: P('pests', 'Other signs of pests',
    'Have pest control inspect monthly and act on their notes.', 'ants insects bugs'),
  pest_entry: P('pests', 'Gaps and open doors that let pests in',
    'Fit door sweeps, repair screens and seal gaps, and stop propping the back door.', 'door sweeps gaps pest proofing'),
  floors_walls: P('maintenance', 'Dirty or damaged floors, walls and ceilings',
    'Deep clean under and behind equipment weekly and keep a repair list for tiles, grout and ceiling panels.', 'floors walls ceilings tiles dirty floors'),
  equipment_repair: P('maintenance', 'Broken or worn equipment (torn gaskets, rust, cracked lids)',
    'Walk the equipment monthly, starting with cooler gaskets and doors, and replace what is torn, rusted or cracked.', 'broken equipment gaskets rust repair coolers'),
  nonfood_surfaces: P('maintenance', 'Grease and buildup on shelves, coolers and equipment exteriors',
    'Put shelves, cooler handles, gaskets and equipment sides on a weekly cleaning list with a name against each.', 'grease buildup dirty shelves non-food contact surfaces'),
  plumbing: P('maintenance', 'Leaks, plumbing and hot water',
    'Fix leaks within days, keep hot water at every sink, and check backflow protection once a year.', 'leaks hot water sink drains water'),
  sewage: P('maintenance', 'Sewage or wastewater problems',
    'Stop preparing food in the affected area and call a plumber at once.', 'waste water sewer backup'),
  ventilation_lighting: P('maintenance', 'Hoods, vents and lighting',
    'Clean hood filters and vents on a schedule and shield or replace bulbs.', 'hood vents lights ventilation lighting'),
  garbage: P('maintenance', 'Trash and dumpster areas',
    'Keep dumpster lids shut, the pad clean and bins emptied before they overflow.', 'trash dumpster waste'),
  restrooms: P('maintenance', 'Restrooms dirty or not stocked',
    'Check restrooms every two hours for cleanliness, soap, towels and a self-closing door.', 'bathroom bathrooms toilet restroom'),
  premises: P('maintenance', 'Clutter, mops and storage areas',
    'Clear out unused equipment and hang mops to dry.', 'clutter storage mops'),
  certified_manager: P('records', 'No certified food safety manager on site',
    'Certify at least one manager for every shift and post the certificates.', 'food manager certification person in charge servsafe'),
  staff_training: P('records', 'Food handler training missing',
    'Track every worker\'s food handler card and train new hires in their first week.', 'food handler card training'),
  permits_signs: P('records', 'Permits, signs and posted reports',
    'Post the current permit, the latest inspection report and handwashing signs.', 'permit license signs'),
  labeling: P('records', 'Food or ingredients not labeled',
    'Label every container taken out of its original package, and list allergens on packaged food.', 'labels allergens'),
  procedures: P('records', 'Written procedures and menu advisories',
    'Write down time-only holding and special processes, and mark raw or undercooked items on the menu.', 'haccp consumer advisory variance'),
};

const key = v => String(v || '').toLowerCase().replace(/[’‘'`]/g, '').replace(/[^a-z0-9]+/g, ' ').trim();
const stem = w => (w.length > 3 ? w.replace(/(?:ies|es|s)$/, m => (m === 'ies' ? 'y' : '')) : w);

/**
 * The area or problem code for what someone typed ("maintenance", "mice",
 * "dirty floors"), else null. An exact code, name or alias wins; else the
 * entry sharing the most words, when one clearly does.
 */
export function resolveProblem(value) {
  const asked = key(value);
  if (!asked) return null;
  const code = asked.replace(/ /g, '_');
  if (AREAS[code] || PROBLEMS[code]) return code;
  const all = [...Object.entries(AREAS), ...Object.entries(PROBLEMS)];
  for (const [c, x] of all) if (key(x.label) === asked) return c;
  const words = asked.split(' ').map(stem).filter(w => w.length > 2 && !['and', 'the', 'food', 'problem', 'issue', 'with', 'finding', 'violation'].includes(w));
  if (!words.length) return null;
  let best = null;
  let bestScore = 0;
  for (const [c, x] of all) {
    const own = new Set(key(`${c} ${x.aliases}`).split(' ').map(stem));
    const label = new Set(key(x.label).split(' ').map(stem));
    const score = words.reduce((n, w) => n + (own.has(w) ? 2 : label.has(w) ? 1 : 0), 0);
    if (score > bestScore) { best = c; bestScore = score; }
  }
  return bestScore >= words.length ? best : null;
}

export const describe = code => {
  if (AREAS[code]) return { code, label: AREAS[code].label, area: code };
  const p = PROBLEMS[code];
  return { code, label: p.label, area: p.area, what_fixes_it: p.fix, foodborne_illness_risk_factor: p.risk };
};
