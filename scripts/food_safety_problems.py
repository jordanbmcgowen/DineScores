"""Sort one cited line of an inspection into a plain problem type.

The food safety insights (scripts/food_safety_insights.py) count how many
kitchens were cited for each problem, nationwide, per state and city, and per
chain. Departments word the same item hundreds of ways, so a line is read in
two steps: the FDA Food Code section it cites, where it cites one (4-601.11
is a dirty food contact surface whoever wrote the line), else the first rule
of RULES its text matches. Order matters: the specific comes before the
general ("hand sink not draining" is a hand sink, "gasket torn on the prep
cooler" a repair, not a temperature).

Codes only: the public wording, the area names and what fixes each problem
are in functions/_lib/insight_problems.js, and tests/test_food_safety_insights.py
holds the two lists together. This never touches a grade: it reads what is
stored and counts it.
"""
import re

# problem code -> area code
PROBLEMS = {
    'holding_temps': 'temperature',
    'cooling': 'temperature',
    'cooking_reheating': 'temperature',
    'thawing': 'temperature',
    'date_marking': 'temperature',
    'thermometers': 'temperature',
    'food_contact_surfaces': 'contamination',
    'sanitizing': 'contamination',
    'food_protection': 'contamination',
    'ice_machine': 'contamination',
    'utensil_storage': 'contamination',
    'food_condition': 'contamination',
    'chemicals': 'contamination',
    'hand_sinks': 'hygiene',
    'handwashing': 'hygiene',
    'bare_hands': 'hygiene',
    'employee_practices': 'hygiene',
    'employee_illness': 'hygiene',
    'rodents': 'pests',
    'roaches': 'pests',
    'flies': 'pests',
    'other_pests': 'pests',
    'pest_entry': 'pests',
    'floors_walls': 'maintenance',
    'equipment_repair': 'maintenance',
    'nonfood_surfaces': 'maintenance',
    'plumbing': 'maintenance',
    'sewage': 'maintenance',
    'ventilation_lighting': 'maintenance',
    'garbage': 'maintenance',
    'restrooms': 'maintenance',
    'premises': 'maintenance',
    'certified_manager': 'records',
    'staff_training': 'records',
    'permits_signs': 'records',
    'labeling': 'records',
    'procedures': 'records',
}
AREAS = ('temperature', 'contamination', 'hygiene', 'pests', 'maintenance', 'records')
OTHER = 'other'

# FDA Food Code sections (the numbers most state codes keep).
SECTIONS = {}
for _code, _secs in {
    'certified_manager': '2-102.11 2-102.12 2-102.20 2-101.11',
    'staff_training': '2-103.11 2-102.13',
    'employee_illness': '2-201.11 2-201.12 2-201.13 2-501.11 2-401.12 2-103.12',
    'handwashing': '2-301.11 2-301.12 2-301.13 2-301.14 2-301.15 2-301.16',
    'employee_practices': '2-302.11 2-303.11 2-304.11 2-401.11 2-402.11 2-403.11 6-403.11 6-305.11 6-501.110',
    'bare_hands': '3-301.11 3-304.15',
    'food_condition': '3-101.11 3-201.11 3-201.12 3-201.13 3-201.14 3-201.15 3-201.16 3-201.17 3-202.13 '
                      '3-202.14 3-202.15 3-202.18 3-203.11 3-203.12 3-701.11 6-404.11 3-202.17 3-202.110',
    'holding_temps': '3-501.16 3-202.11 3-501.11 4-301.11',
    'cooling': '3-501.14 3-501.15',
    'thawing': '3-501.12 3-501.13',
    'cooking_reheating': '3-401.11 3-401.12 3-401.13 3-401.14 3-402.11 3-402.12 3-403.10 3-403.11',
    'date_marking': '3-501.17 3-501.18',
    'thermometers': '4-203.11 4-203.12 4-204.112 4-302.12 4-502.11',
    'food_protection': '3-302.11 3-302.13 3-302.14 3-302.15 3-303.11 3-303.12 3-304.11 3-304.17 3-305.11 '
                       '3-305.12 3-305.13 3-305.14 3-306.11 3-306.12 3-306.13 3-306.14 3-307.11 3-301.12 4-204.13',
    'utensil_storage': '3-304.12 4-901.11 4-901.12 4-903.11 4-903.12 4-904.11 4-904.12 4-904.13 4-904.14 '
                       '4-502.13 4-502.14 4-801.11 4-802.11 4-803.11 4-803.12 4-803.13 3-304.13 4-903.13',
    'sanitizing': '3-304.14 4-302.14 4-302.13 4-501.14 4-501.17 4-501.18 4-501.19 4-501.110 4-501.111 '
                  '4-501.112 4-501.113 4-501.114 4-501.115 4-501.116 4-603.14 4-603.15 4-603.16 4-603.17 '
                  '4-701.10 4-702.11 4-703.11 4-301.12 4-301.13 4-501.15 4-501.16 4-603.13 4-603.12 4-204.115 '
                  '4-204.116 4-204.117 4-302.15',
    'food_contact_surfaces': '4-601.11 4-602.11 4-602.12',
    'nonfood_surfaces': '4-602.13',
    'hand_sinks': '5-202.12 5-203.11 5-204.11 5-205.11 6-301.11 6-301.12 6-301.13 6-301.14',
    'equipment_repair': '4-501.11 4-501.12 4-501.13 4-101.11 4-101.12 4-101.13 4-101.14 4-101.15 4-101.16 '
                        '4-101.17 4-101.18 4-101.19 4-102.11 4-201.11 4-201.12 4-202.11 4-202.12 4-202.15 '
                        '4-202.16 4-202.17 4-202.18 4-204.12 4-204.14 4-204.110 4-204.111 4-205.10 4-402.11 '
                        '4-402.12 4-401.11 4-303.11 4-204.120 4-204.121 4-204.122 4-204.123',
    'ventilation_lighting': '4-202.18 4-204.11 4-301.14 6-202.11 6-202.12 6-303.11 6-304.11 6-501.14',
    'plumbing': '5-101.11 5-102.11 5-103.11 5-103.12 5-104.11 5-202.11 5-202.13 5-202.14 5-202.15 '
                '5-203.13 5-203.14 5-203.15 5-204.12 5-204.13 5-205.12 5-205.13 5-205.14 5-205.15 '
                '5-402.11 5-403.12 5-402.12 5-402.14',
    'sewage': '5-402.13 5-403.11',
    'garbage': '5-501.10 5-501.11 5-501.12 5-501.13 5-501.14 5-501.15 5-501.16 5-501.17 5-501.18 5-501.19 '
               '5-501.110 5-501.111 5-501.112 5-501.113 5-501.114 5-501.115 5-501.116 5-502.11 5-503.11 5-402.15',
    'restrooms': '5-203.12 6-202.14 6-302.11 6-302.10 6-402.11 6-501.18 6-501.19',
    'floors_walls': '6-101.11 6-201.11 6-201.12 6-201.13 6-201.14 6-201.15 6-201.16 6-201.17 6-201.18 '
                    '6-501.11 6-501.12 6-501.13 6-501.17',
    'premises': '6-102.11 6-202.17 6-202.18 6-202.19 6-202.110 6-202.111 6-202.112 6-501.15 6-501.16 '
                '6-501.113 6-501.114 6-501.115',
    'pest_entry': '6-202.13 6-202.15 6-202.16',
    'other_pests': '6-501.111 6-501.112',
    'chemicals': '7-101.11 7-102.11 7-201.11 7-202.11 7-202.12 7-203.11 7-204.11 7-204.12 7-204.13 '
                 '7-204.14 7-205.11 7-206.11 7-206.12 7-206.13 7-207.11 7-207.12 7-208.11 7-209.11 7-301.11',
    'labeling': '3-302.12 3-601.11 3-601.12 3-602.11 3-602.12',
    'procedures': '3-501.19 3-502.11 3-502.12 3-603.11 3-801.11 8-103.11 8-103.12 8-201.13 8-201.14 3-404.11',
    'permits_signs': '8-201.11 8-301.11 8-304.11 8-304.10 8-304.20 8-404.11 8-203.10',
}.items():
    for _s in _secs.split():
        SECTIONS.setdefault(_s, _code)
SECTION_RE = re.compile(r'(?<![\d.-])([2-8]-[1-9]0\d\.\d{2,3})')

_NEG_PEST = re.compile(
    r"\bno (?:(?:evidence|signs?|indication)\b|(?:live|visible) (?:pests?|roach|insect|rodent|fl(?:y|ies)))[^.;]*|\bnot (?:observed|seen|noted)\b[^.;]*"
    r"|\bpest[- ]proof\w*|\bfly ?(?:strips?|traps?|zappers?|paper|swatters?)\b|\broach (?:traps?|bait)\b"
    r"|\b(?:rodent|mouse|rat) (?:traps?|bait|proof\w*)\b", re.I)
_RX = lambda p: re.compile(p, re.I)

# A form item names every pest at once ("Insects, rodents and animals not
# present"): which pest is read from the inspector's own words after it.
_PEST_TITLE = _RX(
    r"(?:presence of |evidence of |no )?(?:insects?|vermin|rodents?|pests?)\s*(?:[,&/]|and|or)[\s\w,&/()\-]{0,60}?"
    r"(?:animals?|birds?|turtles|rodents?|insects?|pests|vermin|decontamination)\b"
    r"(?:[^.:;]{0,40}(?:present|controlled|prohibited|exclusion|excluded))?")

RULES = tuple((code, _RX(p)) for code, p in (
    # pests first: the hardest evidence, and it hides under any item
    ('roaches', r"\broach(?:es)?\b|cockroach"),
    ('rodents', r"\b(?:rodents?|rats?|mice|mouse)\b|\bdroppings?\b|\bexcreta\b|gnaw"),
    ('flies', r"\b(?:house|fruit|drain|phorid)?[ -]?fl(?:y|ies|ys)\b|\bgnats?\b|flying insects?|small flying"),
    ('pest_entry', r"outer openings?|door sweep|daylight|self[- ]clos\w+ (?:exterior|outer|outside|back|door)|weather ?strip"
                   r"|gaps? (?:at|under|around|in|along|between|below)[^.]{0,50}(?:door|wall|pipe|window|threshold)"
                   r"|(?:exterior|outer|outside|back|rear|front|delivery|screen) doors?[^.]{0,60}(?:gap|open|propped|screen|seal|tight|clos)"
                   r"|vermin[- ]?proof|rodent[- ]?proof|pest[- ]proof|insect screen|(?:harborage|entry|entrance) of (?:pests?|insects?|rodents?|vermin)"),
    ('garbage', r"dumpster"),
    ('other_pests', r"\bpests?\b|\binsects?\b|\bvermin\b|\bants?\b|\bmaggots?\b|\bweevils?\b|\bspiders?\b|\bbeetles?\b|infestation"),
    ('plumbing', r"anti-?siphon|back[- ]?flow|vacuum breaker|air ?-?gap"),
    ('sewage', r"\bsewage\b|sewer|waste ?water|\bseptic\b|liquid waste|grey ?water|gray ?water|on[- ]?site waste"),
    ('pest_entry', r"^\W*openings\b"),
    # items whose own words name another problem's
    ('sanitizing', r"(?:manual )?ware ?-?washing[^.]{0,60}(?:solution|procedure)|(?:wash|rinse) solution"),
    ('utensil_storage', r"in[- ]?use (?:food )?(?:dispensing )?utensils?|not stored inverted|stored inverted"),
    ('equipment_repair', r"(?:equipment|utensils?)\b[^.]{0,40}(?:good repair|disrepair|poor repair)"),
    ('food_protection', r"\braw\b[^.]{0,50}\b(?:over|above|separated?|next to|on top of)\b"),
    ('equipment_repair', r"food (?:and|&) non-? ?food[- ]?contact surfaces?[^.]{0,20}cleanable"),
    ('labeling', r"safe handling (?:instruction|label)|product identity|not (?:properly |correctly )?label|unlabell?ed|labell?ed with"),
    ('employee_practices', r"wearing (?:a |an |his |her |their )?(?:wrist ?)?(?:watch|rings?|bracelet|jewel)"),
    ('staff_training', r"employee training|food[- ]handler'?s? (?:card|training|course|permit|certif)|food worker card"),
    ('utensil_storage', r"\b(?:knives|knife|utensils?|tongs|scoops?)\b[^.]{0,20}(?:stored|kept|sitting|placed) (?:in|between|on)|tongs[^.]{0,40}(?:handle|hanging|oven door)"),
    ('premises', r"\bmops?\b(?! ?-?(?:sink|basin))[^.]{0,40}(?:stor|hang|hung|dry|bucket|invert)"),
    ('procedures', r"time (?:as|is|/temperature as) (?:a |used )?[^.]{0,20}(?:public health|control\b)|\btphc\b|consumer advis|reduced oxygen|haccp"),
    ('certified_manager', r"food (?:protection|safety|handler) certificat|certified food|\bcfpm|\bservsafe|serv ?safe|(?:manager|protection)'?s? certif|food manager"),
    ('permits_signs', r"(?:operating|licen[sc]e|permit)\b[^.]{0,50}expired|expired[^.]{0,40}(?:licen[sc]e|permit)|(?:health|food|operating|current|valid|restaurants?) (?:permit|licen[sc]e)|permit (?:not )?posted"),
    ('nonfood_surfaces', r"non[- ]?food[- ]?contact"),
    ('food_contact_surfaces', r"food[- ]?contact surfaces?[^.]{0,40}(?:clean|sanit|soil|unclean|dirty)|food[- ]?contact (?:equipment|surfaces) and"),
    # hands
    ('handwashing', r"(?:\bnot|n't|without|fail\w*|never|no)\b[^.]{0,40}\b(?:wash(?:ed|ing|es)?|wash ?hand\w*) (?:(?:his|her|their|your|the) )?hands?\b|hands? (?:were |was |are )?not (?:being )?wash|without (?:first )?(?:hand ?-?washing|a hand ?-?wash)"),
    ('bare_hands', r"bare[- ]?hands?|hand contact|\bglov(?:e|es|ed)\b|disposable glove"),
    ('hand_sinks', r"hand ?-?(?:wash\w*)?[ -]*(?:washing )?(?:sinks?|stations?|facilit\w+|lavator\w+|basins?)|\bhandsinks?\b|lavator(?:y|ies)\b"
                   r"|\bh(?:and)?\.?w\.? ?sinks?\b|hand ?-?wash(?:ing)?[^.]{0,30}(?:suppl|facilit|accessible|sign|soap|towel|station)"
                   r"|(?:hand )?soap[^.]{0,40}(?:towel|dispens|hand|not (?:provided|available)|missing)|paper towels?|hand (?:towels?|dry\w+|cleaner)"),
    ('handwashing', r"hands?[ -]*wash|wash(?:ed|ing|es)? (?:their |of |your )?hands?|hands? (?:not |are |were )?(?:properly |clean|washed)|clean hands|cleaning of hands|handwash"),
    ('employee_illness', r"employee health|\bill(?:ness)?\b|vomit|diarrh|sick (?:employee|worker|policy)|exclusion|excluded|communicable|reportable|infected|\bdischarge from (?:the )?(?:eye|nose|mouth)|health policy|reporting (?:agreement|of illness)|bodily fluid|\bcuts?,? (?:burns?|wounds?|infection)|bandage"),
    ('employee_practices', r"\bhair\b|hairnet|beard|jewel|fingernail|nail polish|\beat(?:ing)?\b[^.]{0,40}(?:drink|tobacco|smok|area|prep|kitchen)|tobacco|\bsmoking\b(?![^.]{0,20}(?:meat|fish|salmon|brisket))|\bvap(?:e|ing)\b"
                           r"|(?:employee|personal|staff|open|worker)'?s? (?:open )?(?:drink|beverage|cup|food|belonging|item|cloth|cell|phone|purse|effect|care)|personal (?:cleanliness|hygiene|items)|hygienic practice|outer clothing|clean cloth(?:es|ing)|clean outer|dressing (?:room|area)|locker|apron"),
    # temperature
    ('thawing', r"thaw|slack(?:ed|ing)\b|defrost(?:ing|ed)?\b(?! (?:unit|cycle|the (?:freezer|unit)|freezer))"),
    ('date_marking', r"date[- ]?mark|datemark|(?:not|without|no|missing|proper(?:ly)?|un|consume by|use[- ]by|sell[- ]by|discard) ?dat(?:e|es|ed)\b|7[- ]days?\b|seven days|past (?:the |their |its )?(?:use|expir|date|discard)|24 ?(?:hours|hrs?)|prep(?:aration)? dates?|undated|dated\b|dates? (?:on|of) (?:food|prep|open)"),
    ('cooling', r"\bcool(?:ed|ing)\b(?! (?:unit|equipment|system))|cool ?down|rapidly cool|cooling (?:method|time)"),
    ('cooking_reheating', r"re-?heat|(?:cook(?:ed|ing)?) (?:time|temp|to|food to)|cooking temp|undercook|internal temperature|minimum cook|parasite destruct|freezing[^.]{0,30}parasit|pasteuriz"),
    ('thermometers', r"thermomet|thermocouple|temperature (?:measuring|gauge|monitoring device)|temp(?:erature)? (?:log|probe)|probe"),
    ('equipment_repair', r"gasket|(?:door|lid|cooler|freezer|drawer) seals?\b|ice build ?-?up|condensat(?:e|ion)|(?:cooler|refrigerat\w*|freezer|unit|fridge|walk[- ]?in)[^.]{0,50}(?:not (?:working|operat|function|hold|maintain|cold)|in ?operable|broken|repair|rust|leak|disrepair|out of (?:order|service)|unable|incapable|not capable)"),
    ('holding_temps', r"(?:cold|hot|temperature|temp)[ -]*(?:/|and|&)?[ -]*(?:hot |cold )?h(?:old|eld)|holding temp|\b(?:1[0-3]\d|4[1-9]|[5-9]\d) ?(?:°|º|deg\w*|')? ?f\b|\btcs\b|time/temp|time[ -]and[ -]temp|potentially hazardous|\bphfs?\b|temperature control|danger zone|out of temp|ambient (?:air )?temp|proper(?:ly)? temp|(?:safe|required|correct|unsafe) temp|temperatures?\b[^.]{0,30}(?:maintain|food|abuse|above|below|not)|(?:food|items?|cooler|refrigerat\w*|unit)[^.]{0,40}temperature|adequate (?:refrigeration|equipment to maintain)|refrigeration|steam table|above 41|below 135|\b41 ?(?:°|degrees|f)|\b135 ?(?:°|degrees|f)"),
    # contamination
    ('plumbing', r"faucet|\bleak(?:s|ing|y)?\b"),
    ('ice_machine', r"ice (?:machine|maker|bin|chute|scoop holder|dispenser|deflector)|(?:soda|beverage|fountain)[^.]{0,25}nozzle|nozzles?\b"),
    ('chemicals', r"\btoxic\b|\bpoison|chemicals?\b(?! (?:sanit|dish|warewash|test))|pesticid|insecticid|bleach bottle|spray bottles?|raid\b|cleaning (?:agents?|products?|supplies|solution)|(?:oven|glass|window|multi-?purpose|all-?purpose|floor|drain|surface) cleaners?\b|cleaners? (?:stored|kept)|medicine|medication|first[- ]aid|degreaser|detergent"),
    ('sanitizing', r"sanitiz|wip(?:ing|e) ?-?(?:cloth|rag|towel)|test (?:strip|kit|paper)|\bppm\b|chlorine|\bquat|dish ?-?(?:machine|washer|washing)|ware ?-?wash|(?:3|three|2|two)[- ]?(?:comp\w*|bay|vat)|final rinse|\brags?\b|drain ?boards?|(?:wash|rinse) (?:water )?temp"),
    ('nonfood_surfaces', r"non[- ]?food[- ]?(?:contact)?"),
    ('food_contact_surfaces', r"food[- ]?contact|(?:clean|dirty|soiled|unclean|debris|residue|build ?-?up|encrust|mold)[^.]{0,60}(?:cutting board|slicer|can opener|utensil|knives|knife|blender|mixer|prep table|cook ?ware|pans?\b|tongs|microwave|dispenser|container)"
                              r"|(?:cutting boards?|slicer|can opener|utensils?|knives|knife|blender|mixer|microwave|cookware|pans?)\b[^.]{0,60}(?:clean|dirty|soiled|debris|residue|build ?-?up|encrust|mold|score|scratch|groove|resurfac)|cutting boards?|can opener|slicer"),
    ('utensil_storage', r"(?:in[- ]?use|dispensing|clean|serving) (?:equipment|utensil|dish|linen|glass|plate|cook)|utensils?\b[^.]{0,50}(?:stor|invert|handle|air|dry|in[- ]?use|protect|water|scoop)|single[- ]?(?:use|service)|scoops?\b|ice cream dipper|dipper ?well|\blinens?\b|air[- ]?dr(?:y|ied)|wet nest|(?:cups?|bowls?|plates?|pans?|to-go|take ?-?out|utensils?|forks?|straws?)[^.]{0,30}(?:invert|handle|dispens|expos|stor|floor|stack)|invert(?:ed)?\b|toothpick|\bice (?:pick|tongs)"),
    ('food_condition', r"adulterat|spoil|mold|mould|dented|\bcans?\b[^.]{0,20}(?:dent|swollen|damag)|expired (?:food|milk|product|item)|approved source|unapproved|food source|source of food|food (?:in )?(?:good |obtained|received|from)|wholesome|unwholesome|shellstock|shellfish|(?:good )?condition,? (?:safe|sound)|unsafe food|unfit|home ?-?(?:made|prepared|canned)|rotten|slime|usda|inspected meat|returned|reserv(?:ed|ing|ice) (?:of )?food|re-?serv|proper disposition|expired|expiration|out ?-?of ?-?date|distressed|discarded food|safe,? (?:and )?unadulterated"),
    ('food_protection', r"cross[- ]?contam|contaminat|raw\b[^.]{0,60}(?:above|over|next|near|stor|ready|separat|with|beside|top)|uncovered|cover(?:ed|s|ing)?\b[^.]{0,30}food|food[^.]{0,60}(?:uncover|cover|protect|floor|off the|6 ?(?:\"|in|”)|six inch|separat|expos|splash|sneeze|open)|(?:stored|storage|boxes?|items?|containers?|kept|sitting)[^.]{0,30}(?:on|off)(?: of)? (?:the )?(?:\w+ )?(?:floor|ground)|6 ?(?:\"|in\w*|”) (?:off|above)|six inches|separat(?:e|ed|ion|ing)|sneeze ?guard|food (?:storage|display|prep(?:aration)?)\b(?! ?(?:and \w+ )?(?:areas?|sinks?|tables?|surfaces?|rooms?|units?|coolers?|counters?|employee|staff))|unprotected|protect(?:ed|ion)|wash(?:ed|ing)? (?:of )?(?:fruit|produce|vegetab)|(?:fruit|produce|vegetab)\w*[^.]{0,20}wash|buffet|self[- ]?service|grocery bags?|food[- ]grade|double stack|not covered"),
    ('labeling', r"\blabel|unlabel|original container|allergen|identified|identif|common name|calorie|nutrition|ingredient|net weight|misbrand|truth in menu|\bcool\b label"),
    ('procedures', r"haccp|variance|\btphc\b|time as (?:a )?(?:public|control)|time[^.]{0,20}public health control|consumer advis|advisory|written (?:procedure|plan|policy|polic)|raw or undercooked|reduced oxygen|\brop\b|sushi rice|special(?:ized)? process|highly susceptible|procedures|\brecords?\b|\blogs?\b|\breminder statement"),
    # building
    ('restrooms', r"rest ?-?rooms?|toilet|bath ?-?rooms?|feminine|wash ?-?rooms?|urinal"),
    ('garbage', r"garbage|trash|dumpster|refuse|rubbish|recycl|waste (?:recept|contain|can|bin|basket)|grease (?:bin|barrel|contain|recept|storage)|outside storage area|receptacle|compactor|solid waste"),
    ('ventilation_lighting', r"\bvents?\b|ventilat|\bhoods?\b|exhaust|\blight(?:s|ing|bulbs?)?\b|light bulbs?|\bshield|foot[- ]?candle|illuminat|filters?\b|\bbulbs?\b|fire suppression|\bfans?\b"),
    ('plumbing', r"plumb|leak|backflow|back[- ]flow|back ?siphon|air ?-?gap|vacuum breaker|\bdrain|\bpipes?\b|faucet|hot (?:and|&|/|or)? ?(?:cold )?(?:running )?water|water (?:supply|source|heater|pressure|sample|temperature|system|under|line|filter)|potable|running water|\bwell water|\bhose\b|\bsinks?\b|grease (?:trap|intercept)|mop ?sink|spray (?:arm|nozzle|hose)|clog"),
    ('floors_walls', r"\bfloor|\bwalls?\b|ceiling|\btiles?\b|baseboard|\bcov(?:e|ing)\b|physical facilit|grout|caulk|\bpaint|carpet|drywall|\bfrp\b|paneling|facilit(?:y|ies)[^.]{0,30}(?:clean|maintain|repair)"),
    ('certified_manager', r"certified (?:food|kitchen|manager|professional)|food (?:protection |safety )?manager|\bcfpm|\bcfm\b|\bservsafe|person[- ]in[- ]charge|\bpic\b|manager certif|managerial|demonstrat\w+ (?:of )?knowledge|certification of manag|supervis|management|food manager"),
    ('staff_training', r"food handler|\btraining\b|food worker card|handler'?s? (?:card|permit)|employee training|duties|\bcertificates?\b|certification|knowledg"),
    ('permits_signs', r"permit|licen[sc]e|registration|\bposted\b|\bpost\b|placard|\bsigns?\b|signage|inspection report|plan review|\bfees?\b|choking|unauthorized (?:person|remodel)|application|certificate of occup|ownership|approved plans?|notice|heimlich|displayed"),
    ('nonfood_surfaces', r"(?:clean|dirty|soiled|dust|grease|debris|grime|residue|build ?-?up|accumulat|encrust)[^.]{0,80}(?:shel(?:f|ves|ving)|handle|exterior|interior|equipment|cooler|freezer|fryer|oven|stove|grill|cabinet|cart|counter|rack|refrigerat|unit|drawer|table|appliance)"
                         r"|(?:shel(?:f|ves|ving)|handle|exterior|interior|equipment|cooler|freezer|fryer|oven|stove|grill|cabinet|cart|counter|rack|refrigerat\w*|unit|drawer|tables?)\b[^.]{0,80}(?:clean|dirty|soiled|dust|grease|debris|grime|residue|build ?-?up|accumulat|encrust|spill)|equipment[^.]{0,20}clean|deep clean|cleaning frequency"),
    ('equipment_repair', r"equipment|good repair|disrepair|\brust|cracked|broken|chipped|\bworn\b|torn|duct tape|smooth|cleanable|durable|nonabsorbent|non-absorbent|shel(?:f|ves|ving)|refrigerat|freezer|cooler|utensils?|\bhinge|cardboard|\brepair|cabinet|milk crates?|foil|unsealed|\bwood"),
    ('premises', r"premises|clutter|unnecessary|\bmops?\b|broom|maintenance (?:tool|equip)|living|sleeping|laundry|outdoor|exterior|\bpets?\b|\bdogs?\b|\banimals?\b|surroundings|storage area|housekeep|janitorial|cleaning (?:tool|equip)|organiz|patio|weeds"),
    # last resorts
    ('food_contact_surfaces', r"\b(?:utensil|container|surfaces?)\b[^.]{0,40}(?:clean|dirty|soiled)|mildew|(?:clean|dirty|soiled)[^.]{0,40}surfaces?"),
    ('nonfood_surfaces', r"\bclean|dirty|soiled|debris|\bdust|grime|\bgrease\b|build ?-?up|accumulat|residue|unsanitary|sanitary"),
    ('food_condition', r"\bfoods?\b[^.]{0,30}(?:safe|sound|source|condition)|discard"),
))

_NONFOOD_PART = _RX(r"4-601\.11 ?\(?c\)|^\W*(?:\d+\W+)?non-?food")
_HOT = _RX(r"hot[- ]?h[oe]ld|hot hold|\b135\b|not (?:kept |held )?hot|below 1[34]\d|steam table|hot box|warmer|3-501\.16\(?a\)?\(1\)")
_COLD = _RX(r"cold[- ]?h[oe]ld|cold hold|\b41\b|cooler|refrigerat|not (?:kept |held )?cold|fridge|walk[- ]?in|reach[- ]?in|\b(?:4[2-9]|[5-7]\d) ?(?:°|º|deg\w*)? ?f\b|3-501\.16\(?a\)?\(2\)")
_BOTH = _RX(r"(?:hot (?:and|&|/|or) cold|cold (?:and|&|/|or) hot)")


PEST_RULES = tuple(r for r in RULES if PROBLEMS[r[0]] == 'pests')
LINE_RULES = RULES[4:]          # after roaches, rodents, flies and pest_entry
assert [r[0] for r in RULES[:4]] == ['roaches', 'rodents', 'flies', 'pest_entry']


def pest_kind(text):
    """The pest a line names in the inspector's own words, else None."""
    t = _NEG_PEST.sub(' ', _PEST_TITLE.sub(' ', text))
    for code, rx in PEST_RULES:
        if rx.search(t):
            return code
    return None


# Where the item's title ends and the inspector's words begin.
_HEAD_RE = re.compile(r'(?<=[a-z)]{3})(?::\s|\.\s|\s-\s|\s\*\*|;\s)', re.I)
# Titles that say only who was asked, not what was wrong: read the whole line.
_VAGUE = frozenset({'certified_manager', 'staff_training', 'premises', 'permits_signs'})


def _by_rules(text):
    for code, rx in LINE_RULES:
        if rx.search(text):
            return code
    return None


def problem_of(text):
    """The problem code of one cited line (OTHER when nothing fits). `text`
    is what was found, the department's advice already removed."""
    text = ' '.join(str(text or '').split())
    if not text:
        return OTHER
    m = SECTION_RE.search(text)
    code = SECTIONS.get(m.group(1)) if m else None
    if code is None and m:
        code = SECTIONS.get(m.group(1)[:8])
    if code == 'food_contact_surfaces' and _NONFOOD_PART.search(text):
        return 'nonfood_surfaces'
    if code in ('other_pests', 'pest_entry'):
        return pest_kind(text) or code
    if code:
        return code
    low = text.lower()
    titled = _PEST_TITLE.search(low)
    kind = pest_kind(low)
    if titled:
        return kind or 'other_pests'
    if kind in ('roaches', 'rodents', 'flies', 'pest_entry'):
        return kind
    cleaned = _NEG_PEST.sub(' ', low)
    # The item's title says what was cited; the words after it often name
    # other things in passing ("Linens: napkins used with hazardous food").
    m = _HEAD_RE.search(cleaned, 14)
    if m:
        head = _by_rules(cleaned[:m.start()])
        if head and head not in _VAGUE:
            return head
    return _by_rules(cleaned) or OTHER


def holding_side(text):
    """'cold', 'hot' or None (either, or the line does not say) for a
    holding_temps line."""
    if _BOTH.search(text):
        text = _BOTH.sub(' ', text)
    hot, cold = bool(_HOT.search(text)), bool(_COLD.search(text))
    return 'cold' if cold and not hot else 'hot' if hot and not cold else None
