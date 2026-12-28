#!/usr/bin/env python3
"""
jev_reader.py: the DineScores violation READER on TypeSafe's Jev model.

Jev reads, code scores. Jev only ever picks options from fixed lists (a
category, a hazard, a summary phrase). Points (5/2/1), grade cutoffs
(A/B/C/F), the 60/30/10 weighting and the set of hazards that force an F all
live in code, here and in dinescores_pipeline.py, and never change because
of anything Jev says.

    JEV_MODE=off     (default) nothing here runs; the regex functions decide.
    JEV_MODE=shadow  Jev is asked and every answer is cached, but decisions
                     still come from the regex functions.
    JEV_MODE=decide  Jev decides the questions named in JEV_DECIDE
                     (default: all three) when its answer clears that
                     question's confidence floor; everything else falls
                     back to the regex functions.

The pipeline runs apply_to_inspections() once over every fetched record
after the fetch phase (its own --jev-deadline-minutes budget) and the
output paths read the per-record `_jev` result it leaves behind.

Fail open: any error, timeout, 429/529 after retries, malformed answer or a
top answer below its confidence floor means today's regex answers that line.

Same text, same answer, every week: the model id is pinned, every answer is
cached under sha256(model + question-set version + normalized text) in
append-only gzipped JSONL files under data/jev_judgments/, and a cached line
is never re-asked. Changing the questions or the model is a deliberate
version bump (QUESTION_SET_VERSION / JEV_MODEL), which simply misses the
old cache.

Only the violation line goes to the API: no name, address, id, city or
date. The API key lives only in TYPESAFE_API_KEY; it is never logged, never
part of an exception message, and request bodies are never logged either.

Stdlib only (urllib, json, hashlib, gzip, concurrent.futures): the weekly
GitHub runner installs nothing for the pipeline.
"""

import gzip
import hashlib
import http.client
import json
import logging
import os
import random
import re
import socket
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

log = logging.getLogger('dinescores.jev')

# ─── CONSTANTS (the things a reviewer should look at) ────────────────────────

API_URL = 'https://api.typesafe.ai/v1/systemone'
MODELS_URL = 'https://api.typesafe.ai/v1/models'

# Pinned. `jev-latest` moves when a release ships; a model change is a
# deliberate bump here (it changes every cache key, so nothing is reused).
JEV_MODEL = 'jev-1.13.0'

# Bump whenever ANY instruction or criteria text below changes. Part of the
# cache key, so a changed question set never reuses an answer to the old one.
QUESTION_SET_VERSION = 'qs3'

QUESTIONS = ('category', 'hazard', 'summary')

# Pinned by tests/test_jev_reader.py: a wording change must come with a
# version bump, or the cache would hand back answers to the old questions.
PINNED_QUESTION_SET_VERSION = 'qs3'
PINNED_QUESTION_SET_FINGERPRINT = '11d075f8490356fb922cc0e5e1d5bae948e70f0e89d99c5376e32c0486c86416'

# Below the floor, today's regex answers that line. At or above it, Jev
# decides in either direction. Confidence is TypeSafe's choice confidence:
# (p_max - 1/n) / (1 - 1/n). Set from the shadow report's hand-check and
# option-order test (docs/jev-shadow-report.md): below 0.6 the top answer
# flipped on 20-60% of texts when the options were reordered; at or above
# it on 3-4%, and Jev was right on 97-99% of hand-checked disagreements.
CONFIDENCE_FLOORS = {'category': 0.60, 'hazard': 0.60, 'summary': 0.60}

# An F is the strongest thing the site says, so a hazard answer that would
# ADD an F the regex does not give must clear a higher bar. Measured
# 2026-10-10: between 0.6 and 0.7, Jev's added F's were mostly drains read
# as sewage (a sink leaking onto the floor, a sewage odor, grey water),
# while its removed F's were mostly right (flies, unnamed insects, rule
# text the regex fires on). Raising the whole hazard floor to 0.7 would
# have brought about twenty of those regex F's back.
F_ADDING_HAZARD_FLOOR = 0.70

# POLICY: which hazards force an automatic F. Today's stated policy:
# observed rodents, roaches, ants, maggots/larvae or other named vermin, or
# sewage actually backing up, overflowing, leaking or exposed. Flies and
# gnats do not force an F today; the shadow report counts what they would
# add. `pests_unspecified` (pests reported without a kind: "Insects, rodents
# present", "Evidence of rodents or insects observed") is NOT in the set:
# today's regex forces an F on some of those labels and not others, purely
# by wording, so there is no consistent "today" to keep. The shadow report
# shows both outcomes; flipping the policy is a one-line change here.
F_FORCING_HAZARDS = frozenset({'vermin_observed', 'sewage_observed'})
F_FORCING_HAZARDS_WITH_UNSPECIFIED = F_FORCING_HAZARDS | {'pests_unspecified'}
F_FORCING_HAZARDS_WITH_FLIES = F_FORCING_HAZARDS | {'flies_or_gnats_observed'}

# POLICY: a vermin F needs a named vermin. Jev reads "another crawling insect
# named by kind" broadly: crickets, bees, spiders, pill bugs, grasshoppers and
# a can of WD-40 have all come back vermin_observed at 0.74 to 1.00. A
# vermin_observed answer on a line that names none of these is handled like a
# low-confidence answer: today's regex answers that line. Misspellings seen in
# the data ("raoach", "cockoraches") still count. The negated item titles and
# rule text several counties put on every pest citation name rodents
# themselves ("No rodents, insects, birds, or animals:"), so they are removed
# before looking.
NAMED_VERMIN_RE = re.compile(
    r"roach|\br[oa]+ch|cock\w*ch|rodent|\brats?\b|\bmice\b|\bmouse\b|dropping|\bgnaw|\brub(?:bing)? ?mark"
    r"|\bburrow|\bnymphs?\b|\bants?\b|maggot|larva|weevil|beetle|\bmoths?\b|squirrel", re.I)
VERMIN_TITLE_RE = re.compile(
    r"no rodents,? insects,? birds,? (?:or|and) animals"                    # CA counties' item title
    r"|insects?\s*[,;&]?\s*(?:and\s+)?rodents?\s*[,;&]?\s*(?:(?:&|and)\s*)?(?:animals?\s*)?(?:are\s+)?not present"
    #                                                                        ^ Chicago, Omaha, Delaware, Houston
    r"|no evidence of insect contamination,? rodent/other animals"             # Richardson
    r"|removing dead or trapped birds[,;]? insects[,;]? rodents[,;]? and other pests"  # FDA 6-501.112 title
    r"|presence of insects,? rodents,? and other pests"                        # FDA 6-501.111 rule text
    r"|including,? but not limited to,? rodents and insects"                 # Orange County boilerplate
    # Generic pest lists in code titles name no animal: Fort Worth's "Outer
    # openings are not protected against the entrance of flies, insects,
    # rodents and other pests" let a dead cricket in a daycare through, Wake's
    # "free of insects; rodents and other pests" a live spider. Two list words
    # at least, so "Rodents and other pests observed" still names one.
    r"|\b(?:(?:flies|insects?|rodents?|birds?|animals?)\s*(?:,|;|/|&|\band\b|\bor\b)\s*(?:(?:and|or)\s+)?){2,}"
    r"(?:other\s+(?:pests?|animals?|vermin)|pests?\b)"
    r"|\b(?:entry|entrance)\s+of\s+(?:flies,?\s+)?insects\s+(?:and|&)\s+rodents", re.I)  # Detroit, Fort Worth


def names_vermin(text):
    """True when the line names a vermin outside a negated title or rule text,
    and outside the department's standard advice after 'Corrective Actions:'
    (pipeline finding_text: "Rodent proof the rear door" under a door gap
    names no vermin the inspector saw)."""
    t = _pipeline().finding_text(text or '')
    return bool(NAMED_VERMIN_RE.search(VERMIN_TITLE_RE.sub(' ', t)))

HAZARD_OPTIONS = ('vermin_observed', 'pests_unspecified', 'flies_or_gnats_observed',
                  'sewage_observed', 'conditions_only', 'none')

# The 27 fixed phrases _paraphrase_violation can return, in its order.
SUMMARY_PHRASES = (
    'Gaps/Openings (Risk of entry)',
    'Live roaches found',
    'Rodent activity detected',
    'Flies/Gnats present',
    'Sewage backup/issue',
    'Food not kept cold enough',
    'Food not kept hot enough',
    'Food spoiled/unsafe',
    'Dented/Damaged cans',
    'Raw food touching ready-to-eat',
    'Missing thermometers',
    'Hand sink blocked/dirty',
    'Improper hand washing',
    'Worker eating/drinking near food',
    'Hair restraints missing',
    'Long nails/jewelry on staff',
    'Chemicals unsafe/unlabeled',
    'Dirty food contact surfaces',
    'Dishwasher not sanitizing',
    'Mold/Slime in ice machine or bin',
    'No pest control records',
    'Plumbing leaks',
    'Floors/Walls dirty or damaged',
    'Dirty equipment surfaces',
    'Lights missing shields',
    'Vent hood grease buildup',
    'Permit not posted',
)
SUMMARY_NO_MATCH = 'none_of_these'

CACHE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'data', 'jev_judgments')

REQUEST_TIMEOUT = 20.0        # seconds per request
MAX_IN_FLIGHT = 4             # concurrent requests
# Cap on lines per request; shrunk from usage.input_tokens. The price is per
# input token and every line carries its own questions, so a bigger batch
# saves nothing. With three questions a line the 48k budget held about 12
# lines (17,073 lines in 1,423 batches on 2026-12-06), and the neighbouring-
# line check below was measured on batches of that size: keep them there.
LINES_PER_REQUEST = 12
MAX_LINES_PER_REQUEST = 40
TOKEN_BUDGET = 48000          # per request; the API caps a request at 64k tokens
MAX_RETRIES = 4               # on 429/529/5xx/timeouts: 1s, 2s, 4s, 8s (+jitter)
RETRY_BASE_SECONDS = 1.0
RETRY_CAP_SECONDS = 20.0
CHARS_PER_TOKEN = 3.2         # conservative pre-flight estimate; measured usage takes over

# A hazard answer that forces an F (or could, under another policy) is never
# taken from a batched request: it is re-asked with the line alone and the
# single-line answer is what gets cached. Measured 2026-10-10: in 14-line
# batches Jev occasionally answered the hazard question about a neighbouring
# line ("Wiping cloths dirty" came back vermin_observed at confidence 1.0;
# alone it is "none" at 0.9 every time), and a cached misfire on a common
# text would have put a false F on ~1,000 restaurants. The same re-ask
# happens for a "none" on a text that names a pest or sewage outright, so a
# real roach line cannot lose its F to the same confusion.
VERIFY_HAZARDS_ALONE = True
PEST_OR_SEWAGE_HAZARDS = frozenset({'vermin_observed', 'pests_unspecified',
                                    'flies_or_gnats_observed', 'sewage_observed'})
STRONG_HAZARD_WORD_RE = re.compile(
    r'roach|rodent|\bmice\b|\bmouse\b|\brats?\b|dropping|infest|maggot|larva|vermin|'
    r'\bflies\b|\bfly\b|gnat|\bants\b|sewage|sewer|septic', re.I)

# COST: the hazard question is asked only about a line that could be about
# pests or sewage. A line naming no pest or animal, pest-control product,
# sewage, drain or plumbing word, or pest entry point (gap, door, screen ...)
# is not asked it, and decide() reads its hazard as `none`; a line the regex
# reads as an F is always asked, so a filled-in `none` never removes an F.
# Every hazard option but `none` needs one of these words: the criteria list
# them. Measured 2026-12-06 on the 1,019,707 cached lines: 76.6% are not
# asked; Jev had answered `none` on 82.7% of those, too unsure to count on
# 14.1%, conditions_only on 3.3% and a pest or sewage hazard on 14 lines. On
# 150,000 of them the public reading changed on 2.8% (chips 2.7%, the summary
# phrase's level 0.7%, the phrase itself 0.002%, the F never). Each question
# is about a third of a request, so this and dropping the unused category
# question cut the input per line by about 60% (docs/jev-cost-2026-12.md).
# Widen it rather than narrow it: a word left out costs a line its hazard
# answer, a word too many costs a question.
HAZARD_GATE_RE = re.compile(
    r"pest|insect|rodent|roach|r[oa]+ch|cock\w*ch|\bmice\b|\bmouse|\brats?\b|(?:\b|house|fruit|drain)fl(?:y|ies|ys)\b"
    r"|gnat|knat|midge|mosquito|\bants?\b|dropp?ing|\breps?\b|excreta|fec(?:es|al)|excre|urine|gnaw|chew(?:ed|ing)? ?mark"
    r"|paw ?print|rub(?:bing)? ?mark|burrow|nymph|maggot|larva|weevil|beetle|earwig|grasshopper|\bbees?\b|wasp|hornet"
    r"|\bmoths?\b|squirrel|vermin|\bbugs?\b|infest|harbor|harbour|nest|spider|cricket|termite|silverfish|\bbirds?\b"
    r"|pigeon|sparrow|\bbats?\b|lizard|gecko|snake|raccoon|possum|opossum|animal|critter|\bworms?\b|\bmites?\b|flea|\blice\b"
    r"|\btraps?\b|trapped|bait|poison|glue|sticky|raid\b|pesticide|insecticide|exterminat|fly ?strip|zapper|bug ?light|insect ?light"
    r"|sewage|sewer|septic|waste[- ]?water|gr[ea]y[- ]?water|black[- ]?water|effluent|sludge|liquid waste|raw waste|human waste"
    r"|drain|toilet|urinal|backflow|back-flow|back flow|backup|backed|back(?:ing)? up|overflow|air ?gap|air-gap|siphon"
    r"|plumb|cesspool|lift station|grease (?:trap|interceptor)|interceptor|clog|stagnant|standing water|pool(?:ing|ed)? of|puddl"
    r"|\bgaps?\b|\bholes?\b|opening|door|screen|sweep|crack|crevice|\bseal|weather ?strip|propped|entry|entrance|outer open", re.I)


def hazard_question_applies(text):
    """True when the hazard question is worth asking about this line: it
    names a word above, or today's regex reads it as an F (so a hazard
    answer the code fills in can never take an F away)."""
    text = text or ''
    return bool(HAZARD_GATE_RE.search(text)) or bool(_pipeline().has_active_pest_or_sewage(text))

# Chips (data.js `inf`) from code maps over category and hazard, never from
# word fragments again ("WAREWASHING" set hygiene, "prep cooler" set temp).
CHIP_ORDER = ('pests', 'temp', 'hygiene', 'equipment', 'docs')
CHIP_BY_CATEGORY = {
    'temperature_control': 'temp',
    'personal_hygiene': 'hygiene',
    'equipment_utensils': 'equipment',
    'facility_design': 'equipment',
    'water_sewage': 'equipment',
    'general_cleanliness': 'equipment',
    'maintenance': 'equipment',
    'employee_training': 'docs',
    # pest_control: the chip comes from the hazard (a door gap is not "pests")
    # cross_contamination, food_source, food_handling, waste_management,
    # unclassified: no chip, as today (today they only fire on stray words)
}
CHIP_BY_HAZARD = {
    'vermin_observed': 'pests',
    'pests_unspecified': 'pests',
    'flies_or_gnats_observed': 'pests',
    'sewage_observed': 'equipment',
    'conditions_only': 'equipment',
}
CHIP_BY_SUMMARY = {
    'Permit not posted': 'docs',
    'No pest control records': 'docs',
    'Missing thermometers': 'temp',
    # phrases only dinescores_pipeline.summary_phrase_fix gives: a record
    # 'No pest control records' had named wrongly keeps its 'docs' chip
    'No grease trap records': 'docs',
    'No certified food manager': 'docs',
    'No food handler cards': 'docs',
    'No parasite destruction records': 'docs',
    'No time-as-control records': 'docs',
    'No employee health policy': 'docs',
    'Required records missing': 'docs',
}

# A pest or sewage summary phrase is only true when the hazard question saw
# that hazard. When the hazard answer is confident and says otherwise, the
# phrase is dropped (today's truncation is used instead), whichever side
# proposed it, Jev's summary or the regex fallback.
HAZARD_REQUIRED_BY_PHRASE = {
    'Live roaches found': 'vermin_observed',
    'Rodent activity detected': 'vermin_observed',
    'Flies/Gnats present': 'flies_or_gnats_observed',
    'Sewage backup/issue': 'sewage_observed',
}

# Summary severity/category (the vs[].severity / vs[].category fields) from
# code maps. Precedence: an observed hazard, then the phrase, then the
# category. Mirrors summarize_violations' four levels.
ACTIVE = ('CRITICAL', 'Active Hazard')
RISK = ('WARNING', 'Risk Factor')
STRUCTURAL = ('INFO', 'Structural Risk')
MAINT = ('INFO', 'Maintenance')
DOCS = ('INFO', 'Documentation')
SUMMARY_LEVEL_BY_HAZARD = {
    'vermin_observed': ACTIVE,
    'pests_unspecified': ACTIVE,
    'flies_or_gnats_observed': ACTIVE,
    'sewage_observed': ACTIVE,
}
SUMMARY_LEVEL_BY_PHRASE = {
    'Gaps/Openings (Risk of entry)': STRUCTURAL,
    'Live roaches found': ACTIVE,
    'Rodent activity detected': ACTIVE,
    'Flies/Gnats present': ACTIVE,
    'Sewage backup/issue': ACTIVE,
    'Food spoiled/unsafe': ACTIVE,
    'Raw food touching ready-to-eat': ACTIVE,
    'Mold/Slime in ice machine or bin': ACTIVE,
    'Chemicals unsafe/unlabeled': ACTIVE,
    'Food not kept cold enough': RISK,
    'Food not kept hot enough': RISK,
    'Food held at unsafe temperature': RISK,      # FORM_TITLE_PHRASES only
    'Food not protected from contamination': RISK,   # FORM_TITLE_PHRASES only
    'No vomit/diarrhea cleanup plan': DOCS,          # FORM_TITLE_PHRASES only
    'Surfaces not cleanable or in disrepair': MAINT,  # FORM_TITLE_PHRASES only
    'Ventilation or lighting inadequate': MAINT,     # FORM_TITLE_PHRASES only
    'Pests found': ACTIVE,                        # cited pest items only
    'Dented/Damaged cans': RISK,
    'Missing thermometers': RISK,
    'Hand sink blocked/dirty': RISK,
    'Improper hand washing': RISK,
    'Worker eating/drinking near food': RISK,
    'Hair restraints missing': RISK,
    'Long nails/jewelry on staff': RISK,
    'Dirty food contact surfaces': RISK,
    'Dishwasher not sanitizing': RISK,
    'No pest control records': DOCS,
    'Permit not posted': DOCS,
    'Plumbing leaks': MAINT,
    'Floors/Walls dirty or damaged': MAINT,
    'Dirty equipment surfaces': MAINT,
    'Lights missing shields': MAINT,
    'Vent hood grease buildup': MAINT,
    # summary_phrase_fix only (dinescores_pipeline.SUMMARY_FIX_LEVELS)
    'No grease trap records': DOCS,
    'No certified food manager': DOCS,
    'No food handler cards': DOCS,
    'No parasite destruction records': DOCS,
    'No time-as-control records': DOCS,
    'No employee health policy': DOCS,
    'Required records missing': DOCS,
    'Door gaskets torn or dirty': MAINT,
    'Trash bins open or damaged': MAINT,
    'Floor drain cover missing or broken': MAINT,
}
SUMMARY_LEVEL_BY_CATEGORY = {
    'temperature_control': RISK,
    'cross_contamination': RISK,
    'food_source': RISK,
    'personal_hygiene': RISK,
    'food_handling': RISK,
    'equipment_utensils': RISK,
    'employee_training': DOCS,
    'pest_control': STRUCTURAL,
}

# ─── THE QUESTIONS ───────────────────────────────────────────────────────────
# Jev never sees question ids: the full meaning is in the instructions and
# descriptions, and each question names its line in backticks (`line_7`).

CATEGORY_CRITERIA = {
    'pest_control': {
        'what': 'Pests seen or found (rodents, roaches, ants, maggots, flies, gnats, droppings), '
                'and pest-conducive conditions: gaps or holes where pests could enter, missing '
                'door sweeps or screens, harborage, pest-control service or records.',
        'not_for': 'Openings or damage not tied to pests (maintenance).',
    },
    'temperature_control': {
        'what': 'Food held, cooled, reheated, thawed or stored at an unsafe temperature; a cooler '
                'or hot-holding unit not holding temperature; no or inaccurate food thermometer; '
                'time/temperature controls not followed.',
        'not_for': 'Hot water supply (water_sewage); dish machine or sanitizer temperature '
                   '(equipment_utensils).',
    },
    'cross_contamination': {
        'what': 'Raw meat, poultry, seafood or eggs over or touching ready-to-eat food; utensils '
                'or surfaces shared between raw and cooked; allergen controls; toxic chemicals '
                'stored over or beside food or in unlabeled containers.',
        'not_for': 'Surfaces merely unclean (equipment_utensils, general_cleanliness).',
    },
    'personal_hygiene': {
        'what': 'Employees not washing hands or washing wrong, bare-hand contact with ready-to-eat '
                'food, glove misuse, eating, drinking or smoking in prep areas, missing hair '
                'restraints, jewelry or long nails, ill employees, no employee health policy.',
        'not_for': 'The handwashing sink itself blocked, missing or lacking soap, towels or hot '
                   'water (facility_design).',
    },
    'food_source': {
        'what': 'Food from an unapproved source, no shellfish tags or parasite records, spoiled, '
                'moldy, expired or adulterated food, unlabeled or mislabeled packaged food, '
                'home-prepared food.',
        'not_for': 'Date marking of food made on site (food_handling); chemical labels '
                   '(cross_contamination).',
    },
    'water_sewage': {
        'what': 'Water and plumbing: no hot or cold water, low pressure, non-potable water, '
                'backflow prevention device or air gap missing or wrong, leaking or broken '
                'plumbing, drains not working, sewage or wastewater backing up or leaking, '
                'grease interceptor overflow.',
        'not_for': 'A handwashing sink blocked or missing (facility_design).',
    },
    'food_handling': {
        'what': 'Food storage and handling: date marking missing or expired on food made on site, '
                'food uncovered or unprotected, stored on the floor, scoops or utensils left in '
                'food, food past its discard date, consumer advisory missing.',
        'not_for': 'Temperature (temperature_control); raw over ready-to-eat (cross_contamination).',
    },
    'equipment_utensils': {
        'what': 'Food-contact surfaces and equipment: cutting boards, slicers, utensils, prep '
                'tables, ice machines or nozzles not clean or sanitized; dish machines and '
                'warewashing, sanitizer concentration or temperature, test strips, wiping cloths; '
                'equipment not approved or not in good repair.',
        'not_for': 'Non-food-contact surfaces, floors, walls (general_cleanliness); hand washing '
                   '(personal_hygiene).',
    },
    'employee_training': {
        'what': 'Certified food manager or food handler certificate missing or expired, person in '
                'charge lacking knowledge, no training or training records.',
        'not_for': 'Permits or licenses (unclassified); pest-control records (pest_control).',
    },
    'facility_design': {
        'what': 'Fixed facilities: handwashing sink missing, blocked or lacking soap, towels or '
                'hot water; restrooms; mop sink; three-compartment sink; ventilation or hood; '
                'grease trap; lighting too dim; no designated employee area; layout or materials '
                'not approved.',
        'not_for': 'Dirt (general_cleanliness) or disrepair (maintenance) of floors, walls and '
                   'ceilings.',
    },
    'general_cleanliness': {
        'what': 'Non-food-contact surfaces, equipment exteriors, shelving, cooler interiors or '
                'gaskets, floors, walls, ceilings, vents or storage areas dirty, soiled, greasy, '
                'dusty, cluttered or with debris.',
        'not_for': 'Food-contact surfaces (equipment_utensils); structural damage (maintenance).',
    },
    'maintenance': {
        'what': 'Facilities or equipment in disrepair: damaged or missing tiles, peeling paint, '
                'broken doors or fixtures, unsealed surfaces, missing light shields, torn gaskets, '
                'rust.',
        'not_for': 'Openings cited as pest entry or harborage (pest_control); plumbing leaks '
                   '(water_sewage).',
    },
    'waste_management': {
        'what': 'Garbage and refuse: trash overflowing or uncovered, dumpster lids open or area '
                'dirty, grease container issues, recycling, litter.',
        'not_for': 'Sewage or wastewater (water_sewage); food to be discarded (food_handling).',
    },
    'unclassified': {
        'what': 'No category above fits: permit or license postings, consumer advisory signs, '
                'administrative notes, or a line too short or vague to tell.',
    },
}

HAZARD_CRITERIA = {
    'vermin_observed': (
        'On this visit the inspector saw or found a named vermin: rodents (rats, mice, rodent '
        'droppings, gnaw or rub marks, burrows, nesting), cockroaches live or dead, ants, maggots '
        'or larvae, weevils or another crawling insect named by kind, or an infestation of one of '
        'these. Evidence found counts (droppings, dead roaches). Not: flies alone '
        '(flies_or_gnats_observed); "insects" or "pests" with no kind named (pests_unspecified); '
        'pesticide cans, traps, bait or glue boards by themselves (conditions_only); dogs, cats, '
        'birds or other animals (none).'),
    'pests_unspecified': (
        'On this visit pests were reported present, found, observed or infesting without saying '
        'which kind: "insects", "pests", "bugs", "insect carcasses", "rodents or insects", '
        '"Insects, rodents present", "pest infestation", "infestation/activity of '
        'cockroaches/rodents/flies/vermin". The line asserts pests are or were there but does not '
        'name a vermin.'),
    'flies_or_gnats_observed': (
        'On this visit the inspector saw flies, fruit flies, drain flies, gnats or other small '
        'flying insects (dead or alive), and no rodents, roaches, ants, maggots or other named '
        'vermin.'),
    'sewage_observed': (
        'Sewage actually present on this visit: a sewer line, floor drain or toilet backing up or '
        'overflowing, sewage or raw waste on a floor or the ground, an open or broken sewer line, '
        'a failing septic system with sewage present, or a closure for a sewage backup. Not: a '
        'sink, dish machine, ice machine or prep-sink drain line leaking or dripping, even onto '
        'the floor (conditions_only); a grey-water tank or exhaust hood overflowing '
        '(conditions_only); rule text about how sewage shall be conveyed or removed (conditions_only).'),
    'conditions_only': (
        'No pest and no sewage was observed on this visit. The line is a condition, a '
        'requirement, a record, a corrective instruction, or the code\'s own title or definition: '
        'gaps, holes or openings, missing door sweeps or screens, harborage, pest-control service '
        'or records, pest-control products or devices present with no pest reported (Raid or other '
        'pesticide cans, bait, poison, glue boards, traps, fly strips), backflow prevention device '
        'or air gap requirements, a slow or clogged drain with no sewage, a leaking or dripping '
        'drain pipe, sink drain or faucet, wastewater stored in containers, condensation, '
        'instructions such as "remove dead pests", titles such as "Removing Dead or Trapped '
        'Birds, Insects, Rodents and other Pests", and rule text saying what "shall" be done or '
        'when pests "are seen" or "are visible" (for example "pest control shall be required '
        'when live insects are seen").'),
    'none': (
        'The line is about something else: temperature, hygiene, cleaning, equipment, labeling, '
        'training, permits, or live animals such as dogs, cats or birds, which are not pests.'),
}

SUMMARY_CRITERIA = {
    'Gaps/Openings (Risk of entry)': 'Gaps, holes or openings, or missing door sweeps, screens or '
                                     'weather stripping, that could let pests in.',
    'Live roaches found': 'Cockroaches were observed, live or dead.',
    'Rodent activity detected': 'Rodents, rats, mice, droppings, gnaw or rub marks or nesting were '
                                'observed.',
    'Flies/Gnats present': 'Flies, fruit flies, drain flies or gnats were observed.',
    'Sewage backup/issue': 'Sewage was observed backing up, overflowing, pooling or exposed on this '
                           'visit. Not a backflow device, air gap or drainage requirement, and not '
                           'rule text about sewage disposal.',
    'Food not kept cold enough': 'Cold food held above the cold-holding limit, a cooler too warm, or '
                                 'food not cooled fast enough.',
    'Food not kept hot enough': 'Hot food held below the hot-holding limit or reheated insufficiently.',
    'Food spoiled/unsafe': 'Spoiled, moldy, expired, adulterated or contaminated food, or food from '
                           'an unapproved source.',
    'Dented/Damaged cans': 'Dented, swollen or damaged cans or packaging.',
    'Raw food touching ready-to-eat': 'Raw meat, poultry, seafood or eggs stored over, touching or '
                                      'cross-contaminating ready-to-eat food.',
    'Missing thermometers': 'No thermometer in a cooler or hot unit, no probe thermometer, or an '
                            'inaccurate thermometer.',
    'Hand sink blocked/dirty': 'A handwashing sink blocked, inaccessible, used for other purposes, '
                               'dirty, or lacking soap, towels or hot water.',
    'Improper hand washing': 'Employees not washing hands when required, or washing wrong.',
    'Worker eating/drinking near food': 'Employee eating, drinking from an open cup, or using tobacco '
                                        'in a prep or storage area.',
    'Hair restraints missing': 'No hair restraints or beard guards.',
    'Long nails/jewelry on staff': 'Long or artificial nails, or jewelry, while handling food.',
    'Chemicals unsafe/unlabeled': 'Toxic chemicals stored over or beside food, unlabeled chemical '
                                  'containers, or sanitizer far too strong.',
    'Dirty food contact surfaces': 'Food-contact surfaces such as cutting boards, slicers, prep '
                                   'tables, utensils or the ice machine interior not clean or not '
                                   'sanitized.',
    'Dishwasher not sanitizing': 'A dish machine or three-compartment sink with sanitizer '
                                 'concentration or temperature wrong, or no test strips.',
    'Mold/Slime in ice machine or bin': 'Mold, pink slime or black buildup inside an ice machine, '
                                        'ice bin or soda nozzle.',
    'No pest control records': 'Pest-control service or records missing or unavailable.',
    'Plumbing leaks': 'Leaking pipes, faucets or drains; clean-water leaks, not sewage.',
    'Floors/Walls dirty or damaged': 'Floors, walls or ceilings dirty or damaged, missing tiles, or '
                                     'holes not cited as pest entry.',
    'Dirty equipment surfaces': 'Non-food-contact surfaces such as shelves, cooler exteriors, '
                                'gaskets or hood filters dirty or greasy.',
    'Lights missing shields': 'Light shields or end caps missing, unshielded bulbs, or dim lighting.',
    'Vent hood grease buildup': 'Grease on the hood or vent, or dirty hood filters.',
    'Permit not posted': 'Permit, license or inspection report not posted or expired.',
    SUMMARY_NO_MATCH: 'No phrase above is true of what the inspector observed.',
}

CATEGORY_INSTRUCTIONS = {
    'question': 'Which food-safety category best fits what the inspector observed or required in `{line}`?',
    'how_to_read': 'Many lines are shaped "CODE TITLE: observation". Classify the observation '
                   '(the part after the colon), and use the title only to break a tie. When '
                   'the line is a bare code title with no observation, classify the title.',
}
HAZARD_INSTRUCTIONS = {
    'question': 'What does `{line}` report about pests and sewage?',
    'rules': 'Judge only what the inspector observed or found on this visit. An observation says '
             'something was observed, found, noted, seen or present. A code title, a rule, a '
             'corrective instruction, or the code\'s definition of a violation ("premises not '
             'free of insects", "area contaminated by sewage or liquid waste", "dead pests shall '
             'be removed") is not an observation, even when it names insects, rodents or sewage. '
             'If more than one applies, pick the first that applies in this order: '
             'vermin_observed, sewage_observed, pests_unspecified, flies_or_gnats_observed, '
             'conditions_only.',
}
SUMMARY_INSTRUCTIONS = {
    'question': 'Which public summary phrase is true of what the inspector observed in `{line}`?',
    'rules': 'Pick a phrase only if the observation itself supports it. A code title, a rule, a '
             'corrective instruction or the code\'s definition of a violation is not an '
             'observation of it, even when it names pests or sewage. If no phrase is true of '
             'the observation, pick none_of_these.',
}


# Plain phrases for the item titles some inspection forms cite with no
# observation (San Diego, Omaha, LA County: "Proper cold holding
# temperatures"). The summary question asks what the inspector observed, so
# Jev answers none_of_these for a bare title and these counties' summaries
# showed the title itself; rewording the question (tested 2026-10-10) moved
# only 11 of 202 titles. A cited title means that item failed, and where one
# phrase states that failure the site shows it. Pest, flies and sewage titles
# are left out on purpose (those phrases need an observation), and so is any
# title no single phrase fits (equipment, plumbing, ventilation, storage).
# Exact wordings only (any case, item number dropped): a title followed by
# an observation is still read by Jev. Jev's own confident phrase always wins.
FORM_TITLE_PHRASES = {
    'proper hot & cold holding temperatures': 'Food held at unsafe temperature',
    'proper hot and cold holding temperatures': 'Food held at unsafe temperature',
    'proper cold holding temperatures': 'Food not kept cold enough',
    'proper cooling methods': 'Food not kept cold enough',
    'proper cooling methods used; adequate equipment for temperature control': 'Food not kept cold enough',
    'proper cooling time & temperature': 'Food not kept cold enough',
    'proper cooling time and temperature': 'Food not kept cold enough',
    'proper cooling methods / not allowed in limited food preparation mff': 'Food not kept cold enough',
    'proper hot holding temperatures': 'Food not kept hot enough',
    'proper reheating procedures for hot holding': 'Food not kept hot enough',
    'proper reheating procedure for hot holding; for limited food prep, food cooked to order': 'Food not kept hot enough',
    'thermometers -provided, accurate': 'Missing thermometers',
    'thermometers - provided, accurate': 'Missing thermometers',
    'thermometers provided and accurate': 'Missing thermometers',
    'thermometers provided & accurate': 'Missing thermometers',
    'floor, walls and ceilings - built, maintained, clean': 'Floors/Walls dirty or damaged',
    'floors, walls and ceilings - built, maintained, clean': 'Floors/Walls dirty or damaged',
    'floors, walls and ceilings properly built, maintained and clean': 'Floors/Walls dirty or damaged',
    'floors, walls and ceilings: properly built, maintained in good repair and clean': 'Floors/Walls dirty or damaged',
    'floors, walls and ceilings - built, maintained, clean; unobstructed height of at least 74" and 30" horizontal aisle space for occupied mffs': 'Floors/Walls dirty or damaged',
    'physical facilities installed, maintained, and clean': 'Floors/Walls dirty or damaged',
    'nonfood contact surfaces clean': 'Dirty equipment surfaces',
    'non-food contact surfaces clean': 'Dirty equipment surfaces',
    'food contact surfaces clean & sanitized': 'Dirty food contact surfaces',
    'food contact surfaces clean and sanitized': 'Dirty food contact surfaces',
    'food contact surfaces: clean and sanitized': 'Dirty food contact surfaces',
    'food-contact surfaces; cleaned & sanitized': 'Dirty food contact surfaces',
    'food contact surfaces are cleaned and sanitized': 'Dirty food contact surfaces',
    'adequate handwashing facilities supplied & accessible': 'Hand sink blocked/dirty',
    'adequate handwashing facilities supplied and accessible': 'Hand sink blocked/dirty',
    'adequate handwashing facilities; supplied & accessible': 'Hand sink blocked/dirty',
    'hand washing station stocked and available': 'Hand sink blocked/dirty',
    'hands clean & properly washed': 'Improper hand washing',
    'hands clean and properly washed': 'Improper hand washing',
    'hands clean & properly washed; gloves used properly: handwashing': 'Improper hand washing',
    'hands clean and properly washed; gloves used properly: handwashing': 'Improper hand washing',
    'hands clean and properly washed; gloves used properly': 'Improper hand washing',
    'hands clean and properly washed; proper glove use': 'Improper hand washing',
    'proper eating, tasting, drinking or tobacco use': 'Worker eating/drinking near food',
    'proper eating, drinking, or tobacco use': 'Worker eating/drinking near food',
    'toxic substances - properly identified, stored, used': 'Chemicals unsafe/unlabeled',
    'toxic substances properly identified, stored, used': 'Chemicals unsafe/unlabeled',
    'toxic substances properly identified, stored, and used': 'Chemicals unsafe/unlabeled',
    'toxic substances properly identified, stored, & used': 'Chemicals unsafe/unlabeled',
    'food in good condition, safe & unadulterated': 'Food spoiled/unsafe',
    'food in good condition, safe and unadulterated': 'Food spoiled/unsafe',
    'food in good condition, safe, & unadulterated': 'Food spoiled/unsafe',
    'food in good condition, safe, and unadulterated': 'Food spoiled/unsafe',
    'food obtained from approved source': 'Food spoiled/unsafe',
    'food obtained from approved source; compliance with specialized process': 'Food spoiled/unsafe',
    'food obtained from approved source [corrected at time of inspection]': 'Food spoiled/unsafe',
    'warewashing facilities -installed, maintained, used; test strips available': 'Dishwasher not sanitizing',
    'warewashing facilities - installed, maintained, used; test strips available': 'Dishwasher not sanitizing',
    'warewashing facilities: installed, maintained; used; test equipment': 'Dishwasher not sanitizing',
    'warewashing facilities: installed, maintained, used; test equipment': 'Dishwasher not sanitizing',
    'warewashing facilities; installed, maintained, & used; test strips': 'Dishwasher not sanitizing',
    'permits available': 'Permit not posted',
    'no valid permit': 'Permit not posted',
    'signs posted; last inspection report available': 'Permit not posted',
    'grade card, signs, last inspection report available': 'Permit not posted',
    'grade card, signs, last inspection report available; written operational procedures available and followed; restroom letter of agreement': 'Permit not posted',
    # Harris County's TFER form, cited bare (the feed carries no observation).
    # Only the titles today's regex paraphrases WRONGLY are here: "vomiting &
    # diarrheal events" and "contamination prevented" read as a vent hood,
    # "ventilation and lighting" as grease buildup, "surfaces cleanable,
    # properly designed" as dirty surfaces, "thermometers ...; chemical/
    # thermal test strips" as chemicals. The sewage (52) and pest (38) titles
    # stay out as the rule above says; a title the regex leaves verbatim is
    # fine as it is.
    'procedures for responding to vomiting & diarrheal events': 'No vomit/diarrhea cleanup plan',
    'thermometers provided, accurate, and calibrated; chemical/ thermal test strips': 'Missing thermometers',
    'contamination prevented during food preparation, storage, and display': 'Food not protected from contamination',
    'food and nonfood-contact surfaces cleanable, properly designed, constructed, and used': 'Surfaces not cleanable or in disrepair',
    'adequate ventilation and lighting; designated areas used': 'Ventilation or lighting inadequate',
}


# Cited pest items printed without an observation. Several feeds carry only
# the standard wording of the item an inspector cited, never what was seen:
# San Francisco's vermin item reads like an instruction ("Eliminate the
# infestation/activity of cockroaches/rodents/flies/vermin ..."), LA County,
# San Diego and Santa Clara print the form title "No rodents, insects, birds
# or animals", Houston, Delaware, Detroit and Cincinnati the Food Code
# section on pests present or dead pests not removed. Jev reads such a line
# as a requirement (conditions_only) and the citation lost its pest flag.
# Citing the item IS the finding, so these read like Montgomery County's
# "Evidence of rodents or insects observed": pests_unspecified (pest chip,
# CRITICAL summary, no F under F_FORCING_HAZARDS) with the phrase "Pests
# found". NYC's filth-flies item is the same for flies (no F either).
#
# Titles match the WHOLE line only (any case, item number dropped): the same
# titles followed by an observation ("No rodents, insects, birds, or animals:
# 5+ flies observed", Cincinnati's "... Observed dead cockroaches") are still
# Jev's to read, so a named roach keeps its F. Prefixes are only for the two
# feeds that never carry an observation (San Francisco, NYC); Orange County
# prints SF's boilerplate AFTER its observation, so a prefix never matches
# mid-line. Items a county also cites for other reasons are left out on
# purpose: harborage (6-501.111(D)), shipments (A), Las Vegas's "Effective pest
# control measures. Animals restricted", King County's "... entrance
# controlled", Douglas County's "... no unauthorized person", Detroit's
# whole-section 6-501.111 paragraph.
CITED_PEST_ITEM_TITLES = {
    # TFER / FDA form item 38 printed bare: Harris County ("38. ..."), Georgia
    # when the inspector left no note (a title WITH an observation is a
    # different line and stays with Jev)
    'Insects, rodents, and animals not present': 'pests_unspecified',
    # Oklahoma's state form item, shipped by the fetcher under this wording
    # (the state site never carries an observation)
    'Insects, rodents and other pests controlled': 'pests_unspecified',
    # the older TFER form's item 34, which Harris County printed bare before 2025
    'No Evidence of Insect contamination, rodent/other animals': 'pests_unspecified',
    # McKinney's placeholder for item 34 cited with no attributable sentence
    'Pest control item cited on the inspection report; no observation recorded': 'pests_unspecified',
    # LA County; Santa Clara prints the first one bare too
    'NO RODENTS, INSECTS, BIRDS, OR ANIMALS': 'pests_unspecified',
    'NO INSECTS, RODENTS, BIRDS OR ANIMALS PRESENT': 'pests_unspecified',
    # San Diego (item 22 on older forms, 23 now)
    '23. No rodents, insects, birds or animals': 'pests_unspecified',
    '23. No rodents, insects, birds or animals: Vermin': 'pests_unspecified',
    # Delaware
    '6-501.111 Controlling Pests': 'pests_unspecified',
    '6-501.112 Removing Dead or Trapped Birds, Insects, Rodents and other Pest': 'pests_unspecified',
    # Houston: pests found (B), (C); dead pests not removed; the city code's (B)
    '6-501.111(B) The PREMISES shall be maintained free of insects, rodents, and other pests. The presence of '
    'insects, rodents, and other pests shall be controlled to eliminate their presence on the PREMISES by '
    'routinely inspecting the PREMISES for evidence of pests.': 'pests_unspecified',
    '6-501.111(C) The PREMISES shall be maintained free of insects, rodents, and other pests. The presence of '
    'insects, rodents, and other pests shall be controlled to eliminate their presence on the PREMISES by using '
    'methods, if pests are found, such as trapping devices or other means of pest control as specified under '
    '\u00a7\u00a7 7-202.12, 7-206.12, and 7-206.13.': 'pests_unspecified',
    '6-501.112 Dead or trapped birds, insects, rodents, and other pests shall be removed from control devices '
    'and the PREMISES at a frequency that prevents their accumulation, decomposition, or the attraction of '
    'pests': 'pests_unspecified',
    'Removing dead or trapped birds / insects / rodents / other pests. Dead or trapped birds / insects / '
    'rodents / other pests not removed from control devices and the premises at a frequency that prevents the '
    'accumulation or attraction of pests and minimizes exposure to decomposing remains.': 'pests_unspecified',
    'Controlling pests, generally. The presence of insects, rodents, and other pests shall be controlled to '
    'eliminate their presence within the physical facility and its contents and on the contiguous land or '
    'property under the control of the permit holder by routinely inspecting the premises for the evidence of '
    'pests.': 'pests_unspecified',
    # Fort Bend County (MHD) prints item 38's 6-501.112 wording under whichever pest
    # code the inspector cited ("38: 6-501.111 Dead or trapped ... Pg. 191"; the item
    # number and page reference are _item_key's to drop). Houston's 6-501.112 entry
    # above covers the 6-501.112 form; the 6-501.111 form needs its own key. The
    # same text under 6-202.15(A) continues with that rule's wording, so it is never
    # a whole-line match and stays Jev's to read.
    '6-501.111 Dead or trapped birds, insects, rodents, and other pests shall be removed from control devices '
    'and the premises at a frequency that prevents their accumulation, decomposition, or the attraction of '
    'pests': 'pests_unspecified',
    # Detroit
    'Dead or trapped birds, insects, rodents, and other pests shall be removed from control devices and the '
    'PREMISES at a frequency that prevents their accumulation, decomposition, or the attraction of pests.':
        'pests_unspecified',
    'Dead or trapped birds, insects, rodents, and other pests shall be removed from control devices and the '
    'PREMISES at a frequency that prevents their accumulation, decomposition, or the attraction of pests. Not '
    'removed from facility': 'pests_unspecified',
    # Cincinnati
    '6.4(L) - Removing Dead or Trapped Pests The operator failed to remove dead pest(s) in a timely manner.':
        'pests_unspecified',
    '6.4(L) - Facilities: Removing pests: The operator failed to remove dead pest(s) in a timely manner.':
        'pests_unspecified',
    '6.4(K) - Controlling Pests The presence of insects, rodents, and other pests is not being adequately '
    'controlled or minimized.': 'pests_unspecified',
    # Montgomery County MD: the fetcher's own line for the county's "Rodents
    # and Insects" column, the model the comment above names, and the three
    # ways it ships once the county's marks are on it (_moco_line). The
    # county never publishes what was seen. Until 2026-12-12 only Jev's
    # cached answer for the first wording kept the regex's F off it (the
    # regex reads "evidence of rodents" as a sighting); a marked line is a
    # new text with no cached answer.
    'Evidence of rodents or insects observed': 'pests_unspecified',
    'Evidence of rodents or insects observed. Corrected on site.': 'pests_unspecified',
    'Evidence of rodents or insects observed. Repeat violation.': 'pests_unspecified',
    'Evidence of rodents or insects observed. Corrected on site. Repeat violation.': 'pests_unspecified',
}
CITED_PEST_ITEM_PREFIXES = {
    # San Francisco: the state code's standard description, never an observation
    'Eliminate the infestation/activity of cockroaches/rodents/flies/vermin': 'pests_unspecified',
    # NYC: the city's standard description of violation 04N
    'Filth flies or food/refuse/sewage associated with (FRSA) flies or other nuisance pests in establishment':
        'flies_or_gnats_observed',
    # Mississippi (MSDH): checklist item 36, shipped with the fixed notes
    # "(not corrected)" / "(corrected during the inspection)", never an observation
    'Insects, rodents and animals not present; no unauthorized persons': 'pests_unspecified',
}
CITED_ITEM_PHRASES = {
    'pests_unspecified': 'Pests found',
    'flies_or_gnats_observed': 'Flies/Gnats present',
}


def _item_key(text):
    """Lowercase, item number dropped ("23. ", MyHealthDepartment's "38: "),
    whitespace collapsed, the literal "\\r\\n" one feed leaves at the end and
    the page reference Fort Bend County prints after every line (" Pg. 191")
    removed, trailing punctuation stripped."""
    t = re.sub(r'(?:\\[rn])+\s*$', '', (text or '').lower())
    t = re.sub(r'^\s*\d+[a-z]?[.:]\s*', '', t)
    t = re.sub(r'\s*\bpg\.?\s*\d+(?:\s*-\s*\d+)?\s*$', '', t)
    return re.sub(r'\s+', ' ', t).strip(' .;:')


_CITED_TITLE_KEYS = {_item_key(t): h for t, h in CITED_PEST_ITEM_TITLES.items()}
_CITED_PREFIX_KEYS = tuple((_item_key(p), h) for p, h in CITED_PEST_ITEM_PREFIXES.items())


def cited_pest_item(text):
    """The hazard a cited pest item stands for (pests_unspecified or
    flies_or_gnats_observed), or None when the line is not one."""
    key = _item_key(text)
    hazard = _CITED_TITLE_KEYS.get(key)
    if hazard:
        return hazard
    for prefix, hazard in _CITED_PREFIX_KEYS:
        if key.startswith(prefix):
            return hazard
    return None


def form_title_phrase(text):
    """The phrase for a bare cited form title (exact wording, any case, item
    number dropped), or None."""
    t = re.sub(r'\s+', ' ', re.sub(r'^\s*\d+[a-z]?\.\s*', '', (text or '').lower())).strip(' .;:')
    return FORM_TITLE_PHRASES.get(t)

def category_options():
    """The 13 VIOLATION_CATEGORIES (pipeline order) plus unclassified."""
    return list(_pipeline().VIOLATION_CATEGORIES) + ['unclassified']


def build_questions(indices, asked=None):
    """The questions for every `line_<i>` in indices: all three, or for each
    i only the questions asked[i] names (asked: {i: iterable}). The wording
    of a question never depends on which others are asked: TypeSafe answers
    each question on its own against the same state, so an answer to a
    question asked alone is the answer it gets beside the others. Pure."""
    cats = category_options()
    missing = [c for c in cats if c not in CATEGORY_CRITERIA]
    if missing:
        raise RuntimeError(f'CATEGORY_CRITERIA lacks {missing}')
    questions = {}
    for i in indices:
        line = f'line_{i}'
        want = set(QUESTIONS) if asked is None else set(asked[i])
        if 'category' in want:
            questions[f'category_{i}'] = {
                'type': 'choice',
                'instructions': {k: v.format(line=line) for k, v in CATEGORY_INSTRUCTIONS.items()},
                'criteria': {c: CATEGORY_CRITERIA[c] for c in cats},
            }
        if 'hazard' in want:
            questions[f'hazard_{i}'] = {
                'type': 'choice',
                'instructions': {k: v.format(line=line) for k, v in HAZARD_INSTRUCTIONS.items()},
                'criteria': {h: HAZARD_CRITERIA[h] for h in HAZARD_OPTIONS},
            }
        if 'summary' in want:
            questions[f'summary_{i}'] = {
                'type': 'choice',
                'instructions': {k: v.format(line=line) for k, v in SUMMARY_INSTRUCTIONS.items()},
                'criteria': {p: SUMMARY_CRITERIA[p] for p in SUMMARY_PHRASES + (SUMMARY_NO_MATCH,)},
            }
    return questions


_Q_CHARS = None


def _question_chars(questions=QUESTIONS):
    """JSON size of the given questions for one line (sizes cached)."""
    global _Q_CHARS
    if _Q_CHARS is None:
        _Q_CHARS = {q: len(json.dumps(build_questions([0], {0: (q,)}), separators=(',', ':')))
                    for q in QUESTIONS}
    return sum(_Q_CHARS[q] for q in questions)


def question_set_fingerprint():
    """sha256 of the question set text: a guard that QUESTION_SET_VERSION was
    bumped when the wording changed (the tests pin this)."""
    blob = json.dumps(build_questions([7]), sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(blob.encode('utf-8')).hexdigest()


# ─── MODE ────────────────────────────────────────────────────────────────────

MODES = ('off', 'shadow', 'decide')


def jev_mode(env=None):
    env = os.environ if env is None else env
    mode = (env.get('JEV_MODE') or 'off').strip().lower()
    if mode not in MODES:
        log.warning(f"JEV_MODE={mode!r} is not one of {MODES}; using 'off'")
        return 'off'
    return mode


def decide_questions(env=None):
    """JEV_DECIDE=hazard,summary,category: the questions Jev decides in
    decide mode. Anything not listed stays shadow. Default: all three."""
    env = os.environ if env is None else env
    raw = (env.get('JEV_DECIDE') or '').strip()
    if not raw:
        return set(QUESTIONS)
    chosen = {q.strip().lower() for q in raw.split(',') if q.strip()}
    unknown = chosen - set(QUESTIONS)
    if unknown:
        log.warning(f'JEV_DECIDE names unknown questions {sorted(unknown)}; ignoring them')
    return chosen & set(QUESTIONS)


# ─── NORMALIZATION, KEYS, TIER MARKERS ───────────────────────────────────────

_WS_RE = re.compile(r'\s+')


def normalize_text(text):
    """Whitespace-collapsed, stripped. Case is kept (it carries meaning)."""
    return _WS_RE.sub(' ', str(text or '')).strip()


def judgment_key(text, question_set=QUESTION_SET_VERSION, model=JEV_MODEL):
    """sha256 over (model id, question-set version, normalized text)."""
    h = hashlib.sha256()
    h.update(model.encode('utf-8'))
    h.update(b'\x1f')
    h.update(question_set.encode('utf-8'))
    h.update(b'\x1f')
    h.update(normalize_text(text).encode('utf-8'))
    return h.hexdigest()


# Explicit tier markers that some sources embed in the text. A tier the
# source states wins over SEVERITY_MAP. Traps that are NOT markers:
# Cincinnati's Ohio-code paragraph letters "3717-1-04.8(P) -" / "4(P) -"
# (a digit right before the parenthesis) and Boston's paragraph ranges
# "(A)-(P)" (a hyphen right before it). Neither is followed by the colon
# that the real "(P):" marker carries, and the lookbehind rejects them even
# when one is.
TIER_MARKER_RE = re.compile(
    r'(?<![\w)\]\-])\((P|Pf|C)\)\s*:'                 # "(P):", "(Pf):", "(C):"
    r'|\*\*\s*(P|PF|Pf|C)\s*\*\*'                      # "**P**"
    r'|;\s*(Priority Foundation|Priority|Core)\s*;',  # "; Priority;"
)
_MARKER_TIER = {
    'p': 'priority', 'pf': 'priority_foundation', 'c': 'core',
    'priority': 'priority', 'priority foundation': 'priority_foundation', 'core': 'core',
}


def parse_tier_marker(text):
    """'priority' | 'priority_foundation' | 'core' | None from an explicit
    marker in the text. Pure."""
    m = TIER_MARKER_RE.search(text or '')
    if not m:
        return None
    token = next(g for g in m.groups() if g)
    return _MARKER_TIER.get(token.strip().lower())


# ─── PIPELINE ACCESS (lazy: the pipeline may import this module later) ───────

_PIPELINE = None


def _pipeline():
    global _PIPELINE
    if _PIPELINE is None:
        import dinescores_pipeline
        _PIPELINE = dinescores_pipeline
    return _PIPELINE


# ─── ERRORS ──────────────────────────────────────────────────────────────────

class JevError(Exception):
    """Base: anything that means 'fall back to the regex for these lines'."""


class JevAuthError(JevError):
    """401: the key is missing or invalid. Not retried; disables Jev for the run."""


class JevRequestError(JevError):
    """422: our request failed validation. Not retried as-is."""


class JevUnavailable(JevError):
    """429/529/5xx after retries, timeouts, connection errors."""


class JevMalformed(JevError):
    """The response was not the documented shape."""


# ─── CLIENT ──────────────────────────────────────────────────────────────────

class JevClient:
    """Thin urllib client for POST /v1/systemone with bounded retries.

    Test seams: open_fn(request, timeout) replaces urllib.request.urlopen;
    sleep_fn and rng replace time.sleep and the jitter source.
    """

    def __init__(self, api_key=None, model=JEV_MODEL, timeout=REQUEST_TIMEOUT,
                 max_retries=MAX_RETRIES, open_fn=None, sleep_fn=time.sleep,
                 rng=None, deadline=None, time_fn=time.time):
        key = os.environ.get('TYPESAFE_API_KEY', '') if api_key is None else api_key
        self._key = (key or '').strip()
        self.model = model
        self.timeout = timeout
        self.max_retries = max_retries
        self._open = open_fn or (lambda req, timeout: urllib.request.urlopen(req, timeout=timeout))
        self._sleep = sleep_fn
        self._rng = rng or random.Random()
        self.deadline = deadline          # epoch seconds; retries never sleep past it
        self._time = time_fn

    def __repr__(self):
        return f'JevClient(model={self.model!r}, configured={self.configured})'

    @property
    def configured(self):
        return bool(self._key)

    def _scrub(self, s):
        """Remove the key from anything that could be logged or raised."""
        s = str(s)
        if self._key and self._key in s:
            s = s.replace(self._key, '[REDACTED]')
        return s

    def _headers(self):
        return {'Authorization': f'Bearer {self._key}', 'Content-Type': 'application/json',
                'Accept': 'application/json', 'User-Agent': 'dinescores-jev-reader/1'}

    def _do(self, request):
        """One HTTP exchange. Returns (status, body_text, headers). Raises
        JevUnavailable on network-level failure. Never logs the body."""
        try:
            resp = self._open(request, self.timeout)
            status = getattr(resp, 'status', None) or resp.getcode()
            body = resp.read()
            headers = getattr(resp, 'headers', None) or {}
            return status, body.decode('utf-8', 'replace') if isinstance(body, bytes) else str(body), headers
        except urllib.error.HTTPError as e:
            try:
                body = e.read()
            except Exception:
                body = b''
            return e.code, body.decode('utf-8', 'replace') if isinstance(body, bytes) else str(body), e.headers or {}
        except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError,
                http.client.HTTPException, OSError) as e:
            raise JevUnavailable(f'network error: {type(e).__name__}: {self._scrub(e)[:200]}')

    def list_models(self):
        """GET /v1/models (spends no tokens). Returns the parsed JSON."""
        if not self.configured:
            raise JevAuthError('TYPESAFE_API_KEY is not set')
        req = urllib.request.Request(MODELS_URL, headers=self._headers(), method='GET')
        status, text, _ = self._do(req)
        if status == 401:
            raise JevAuthError('401 unauthorized from /v1/models (check TYPESAFE_API_KEY)')
        if status != 200:
            raise JevUnavailable(f'HTTP {status} from /v1/models')
        try:
            return json.loads(text)
        except ValueError:
            raise JevMalformed('/v1/models did not return JSON')

    def system_one(self, state, questions):
        """POST /v1/systemone. Returns the parsed response dict or raises a
        JevError subclass. 429/529/5xx and network errors are retried with
        exponential backoff and jitter, honoring Retry-After, never past the
        deadline."""
        if not self.configured:
            raise JevAuthError('TYPESAFE_API_KEY is not set')
        body = json.dumps({'model': self.model, 'state': state, 'questions': questions},
                          ensure_ascii=False, separators=(',', ':')).encode('utf-8')
        attempt = 0
        while True:
            req = urllib.request.Request(API_URL, data=body, headers=self._headers(), method='POST')
            try:
                status, text, headers = self._do(req)
                err = None
            except JevUnavailable as e:
                status, text, headers, err = None, '', {}, e
            if err is None:
                if status == 200:
                    return self._parse(text)
                if status == 401:
                    raise JevAuthError('401 unauthorized (check TYPESAFE_API_KEY)')
                if status == 422:
                    raise JevRequestError(f'422 unprocessable: {self._scrub(text)[:300]}')
                if status in (429, 529) or (status is not None and 500 <= status < 600):
                    err = JevUnavailable(f'HTTP {status}')
                else:
                    raise JevError(f'HTTP {status}: {self._scrub(text)[:200]}')
            # retryable
            if attempt >= self.max_retries:
                raise JevUnavailable(f'{err} after {attempt} retries')
            delay = min(RETRY_CAP_SECONDS, RETRY_BASE_SECONDS * (2 ** attempt))
            delay *= 0.5 + self._rng.random()          # jitter: 0.5x .. 1.5x
            retry_after = _retry_after_seconds(headers)
            if retry_after is not None:
                delay = max(delay, min(retry_after, RETRY_CAP_SECONDS * 3))
            if self.deadline is not None and self._time() + delay > self.deadline:
                raise JevUnavailable(f'{err}; deadline reached before retry')
            log.info(f'Jev: {err}; retry {attempt + 1}/{self.max_retries} in {delay:.1f}s')
            self._sleep(delay)
            attempt += 1

    def _parse(self, text):
        try:
            data = json.loads(text)
        except ValueError:
            raise JevMalformed('response is not JSON')
        if not isinstance(data, dict) or not isinstance(data.get('answers'), dict):
            raise JevMalformed('response lacks an answers map')
        return data


def _retry_after_seconds(headers):
    try:
        v = headers.get('Retry-After') if hasattr(headers, 'get') else None
    except Exception:
        v = None
    if not v:
        return None
    try:
        return float(v)
    except ValueError:
        return None


# ─── CACHE ───────────────────────────────────────────────────────────────────

class JudgmentCache:
    """Append-only: load every data/jev_judgments/*.jsonl.gz at start; each
    run writes ONE new file holding only the answers it had to ask for.

    Record: {"k": key, "m": model, "q": question-set version, "t": normalized
    text, "a": {question: {"c": choice, "p": confidence, "pr": {option:
    probability >= 0.005}}}, "ts": utc iso}.
    """

    def __init__(self, directory=CACHE_DIR):
        self.directory = directory
        self._mem = {}
        self._new = {}
        self._lock = threading.Lock()
        self.loaded_files = 0

    def load(self, only=None):
        """Every record, or with `only` (a set of keys) those alone: all
        three million held at once take about 10 GB."""
        if not os.path.isdir(self.directory):
            return self
        for name in sorted(os.listdir(self.directory)):
            if not name.endswith('.jsonl.gz'):
                continue
            path = os.path.join(self.directory, name)
            try:
                with gzip.open(path, 'rt', encoding='utf-8') as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        if only is not None and line.startswith('{"k":"') and line[6:line.find('"', 6)] not in only:
                            continue
                        try:
                            rec = json.loads(line)
                        except ValueError:
                            continue
                        k = rec.get('k')
                        if k and isinstance(rec.get('a'), dict) and (only is None or k in only):
                            self._mem[k] = rec
                self.loaded_files += 1
            except (OSError, EOFError) as e:
                log.warning(f'Jev cache: could not read {name}: {e}')
        return self

    def __len__(self):
        return len(self._mem)

    def get(self, key):
        return self._mem.get(key)

    def put(self, key, rec):
        with self._lock:
            self._mem[key] = rec
            self._new[key] = rec

    @property
    def pending(self):
        return len(self._new)

    def flush(self, label='run'):
        """Write this run's new answers to one new gzipped JSONL file.
        Returns the path, or None when nothing new was asked."""
        with self._lock:
            if not self._new:
                return None
            recs = list(self._new.values())
            self._new = {}
        os.makedirs(self.directory, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        safe = re.sub(r'[^A-Za-z0-9_-]+', '-', label)[:40] or 'run'
        path = os.path.join(self.directory, f'jev_{stamp}_{safe}.jsonl.gz')
        n = 0
        while os.path.exists(path):
            n += 1
            path = os.path.join(self.directory, f'jev_{stamp}_{safe}-{n}.jsonl.gz')
        with gzip.open(path, 'wt', encoding='utf-8') as f:
            for rec in recs:
                f.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
        log.info(f'Jev cache: wrote {len(recs)} new judgments to {os.path.basename(path)}')
        return path


# A line whose people's names the pipeline took out (dinescores_pipeline
# unname_records, before this reader runs) -> the line as it was read, with
# the name in. judge_texts looks a line up under its old text first, so a
# line judged before keeps its own answer (no request, no change of grade),
# and stores that answer under the new text too, so the run's cache file
# holds the line without the name and D1 readers that look lines up by their
# stored text find it.
TEXT_ALIASES = {}


def alias_text(new, old):
    """Record that `new` is `old` with people's names taken out."""
    nn, no = normalize_text(new), normalize_text(old)
    if nn and no and nn != no:
        TEXT_ALIASES.setdefault(nn, no)


def record_questions(rec):
    """The questions a cache record was asked: its 'n', or all three for the
    records written before 2026-12-06, which were always asked all three."""
    n = (rec or {}).get('n')
    return set(n) & set(QUESTIONS) if isinstance(n, list) else set(QUESTIONS)


def judgment_from_record(rec):
    """Cache record -> judgment dict {question: {'choice','confidence','probabilities'}}."""
    out = {}
    for q, a in (rec.get('a') or {}).items():
        if isinstance(a, dict) and 'c' in a:
            out[q] = {'choice': a['c'], 'confidence': float(a.get('p') or 0.0),
                      'probabilities': dict(a.get('pr') or {})}
    return out


# ─── READER (batching, concurrency, fail-open orchestration) ─────────────────

class JevReader:
    """Asks Jev about violation lines, through the cache, in batches, with
    bounded concurrency. judge_texts() never raises: anything that goes wrong
    leaves those lines unjudged (None), and the pure decide() functions then
    use today's regex for them."""

    def __init__(self, mode='off', client=None, cache=None, floors=None,
                 lines_per_request=LINES_PER_REQUEST, max_in_flight=MAX_IN_FLIGHT,
                 token_budget=TOKEN_BUDGET, deadline=None, decide=None, time_fn=time.time,
                 ask=None, gate_hazard=False):
        self.mode = mode if mode in MODES else 'off'
        self.client = client or JevClient(deadline=deadline)
        self.cache = cache if cache is not None else JudgmentCache()
        self._cache_loaded = cache is not None and len(cache) > 0
        self.floors = dict(CONFIDENCE_FLOORS)
        if floors:
            self.floors.update(floors)
        self.lines_per_request = max(1, min(MAX_LINES_PER_REQUEST, int(lines_per_request)))
        self.max_in_flight = max(1, int(max_in_flight))
        self.token_budget = token_budget
        self.deadline = deadline
        self.decide_set = set(QUESTIONS) if decide is None else set(decide)
        # The questions asked about a line not yet in the cache. In decide
        # mode only the ones decided: a shadow answer costs as much as one
        # that is used (the category question alone was 41% of every request
        # and moved nothing). Shadow mode asks all three; it exists to measure.
        if ask is not None:
            self.ask_set = set(ask) & set(QUESTIONS)
        else:
            self.ask_set = set(self.decide_set) if self.mode == 'decide' else set(QUESTIONS)
        self.gate_hazard = bool(gate_hazard)
        self._time = time_fn
        self._disabled = None     # reason string once Jev is switched off for the run
        self._lock = threading.Lock()
        self._tokens_per_char = None
        self.stats = {
            'mode': self.mode, 'requests': 0, 'request_failures': 0, 'lines_asked': 0,
            'lines_judged': 0, 'lines_cached': 0, 'lines_fallback': 0,
            'fallback_reasons': {}, 'input_tokens': 0, 'output_tokens': 0,
            'latency_total': 0.0, 'latency_max': 0.0, 'cache_files_written': [],
            'hazard_verified_alone': 0, 'hazard_changed_on_verify': 0,
            'questions_asked': {q: 0 for q in QUESTIONS}, 'hazard_not_asked': 0,
            'lines_unnamed_alias': 0,
        }

    @classmethod
    def from_env(cls, env=None, deadline=None, cache_dir=None):
        env = os.environ if env is None else env
        mode = jev_mode(env)
        gate = (env.get('JEV_HAZARD_GATE') or 'on').strip().lower() not in ('off', '0', 'false', 'no')
        reader = cls(mode=mode, client=JevClient(api_key=env.get('TYPESAFE_API_KEY'), deadline=deadline),
                     cache=JudgmentCache(cache_dir or CACHE_DIR), deadline=deadline,
                     decide=decide_questions(env) if mode == 'decide' else set(),
                     gate_hazard=mode == 'decide' and gate)
        if mode != 'off' and not reader.client.configured:
            log.warning(f'JEV_MODE={mode} but TYPESAFE_API_KEY is not set: Jev is off for this run')
            reader._disabled = 'no key'
        return reader

    # -- public ---------------------------------------------------------------

    @property
    def active(self):
        return self.mode != 'off' and self._disabled is None and self.client.configured

    def judge_texts(self, texts, label='run'):
        """Judge every distinct line in `texts`. Returns {normalized text:
        judgment or None}. Never raises. In mode 'off' makes no requests and
        returns an empty map."""
        if self.mode == 'off':
            return {}
        if not self._cache_loaded:
            self.cache.load()
            self._cache_loaded = True
            log.info(f'Jev cache: {len(self.cache)} judgments from {self.cache.loaded_files} files')
        wanted = {}
        for t in texts:
            nt = normalize_text(t)
            if nt and nt not in wanted:
                wanted[nt] = judgment_key(nt, QUESTION_SET_VERSION, self.client.model)
        results = {}
        misses = []
        for nt, key in wanted.items():
            rec = None
            if nt in TEXT_ALIASES:
                # the line as it was read first: two lines that differ only in
                # a name may have been answered differently
                old = self.cache.get(judgment_key(TEXT_ALIASES[nt], QUESTION_SET_VERSION, self.client.model))
                if old is not None:
                    rec = dict(old, k=key, t=nt)
                    if self.cache.get(key) != rec:
                        self.cache.put(key, rec)
                    self.stats['lines_unnamed_alias'] += 1
            if rec is None:
                rec = self.cache.get(key)
            need = self.questions_for(nt)
            lacking = tuple(q for q in need if rec is None or q not in record_questions(rec))
            if rec is not None and not lacking:
                results[nt] = judgment_from_record(rec)
                self.stats['lines_cached'] += 1
            elif not lacking:
                results[nt] = None              # nothing worth asking: today's regex reads it
            else:
                # a cached line asked fewer questions than this run needs keeps
                # its answers and is asked only the ones it lacks
                results[nt] = judgment_from_record(rec) if rec is not None else None
                misses.append((nt, lacking, rec))
        if misses and self.active:
            self._ask_all(misses, results)
        elif misses:
            self._count_fallback(len(misses), self._disabled or 'jev inactive')
        return results

    def questions_for(self, nt):
        """The questions this reader asks about a line, in QUESTIONS order."""
        asked = set(self.ask_set)
        if 'hazard' in asked and self.gate_hazard and not hazard_question_applies(nt):
            asked.discard('hazard')
        return tuple(q for q in QUESTIONS if q in asked)

    def flush_cache(self, label='run'):
        path = self.cache.flush(label)
        if path:
            self.stats['cache_files_written'].append(path)
        return path

    def summary_lines(self):
        """Human-readable coverage for the run summary."""
        s = self.stats
        lines = [f"Jev mode={s['mode']} model={self.client.model} qs={QUESTION_SET_VERSION}",
                 f"  lines: {s['lines_cached']} cached, {s['lines_judged']} judged this run, "
                 f"{s['lines_fallback']} fell back",
                 f"  requests: {s['requests']} ({s['request_failures']} failed), "
                 f"{s['input_tokens']} input tokens, {s['output_tokens']} output tokens"]
        if s['requests']:
            lines.append(f"  latency: mean {s['latency_total'] / s['requests']:.2f}s, max {s['latency_max']:.2f}s")
        if s['lines_asked']:
            asked = ', '.join(f"{q} {s['questions_asked'][q]}" for q in QUESTIONS if s['questions_asked'][q])
            lines.append(f"  questions asked: {asked}; hazard not asked (no pest or sewage word): "
                         f"{s['hazard_not_asked']}")
        if s['hazard_verified_alone']:
            lines.append(f"  hazards re-asked alone: {s['hazard_verified_alone']}, "
                         f"answer changed on {s['hazard_changed_on_verify']}")
        for reason, n in sorted(s['fallback_reasons'].items(), key=lambda kv: -kv[1]):
            lines.append(f'  fallback: {n} lines: {reason}')
        if self._disabled:
            lines.append(f'  Jev disabled for the run: {self._disabled}')
        return lines

    # -- internals ------------------------------------------------------------

    def _count_fallback(self, n, reason):
        with self._lock:
            self.stats['lines_fallback'] += n
            self.stats['fallback_reasons'][reason] = self.stats['fallback_reasons'].get(reason, 0) + n

    def _past_deadline(self):
        return self.deadline is not None and self._time() > self.deadline

    def _ask_all(self, misses, results):
        """Batch the misses ((text, questions, cached record or None)) and run
        up to max_in_flight requests at once. Batches are formed up front at
        the current size; the size adapts from usage.input_tokens for later
        batches."""
        pending = list(misses)
        pos = 0
        with ThreadPoolExecutor(max_workers=self.max_in_flight) as pool:
            futures = {}
            while pos < len(pending) or futures:
                while pos < len(pending) and len(futures) < self.max_in_flight and self.active \
                        and not self._past_deadline():
                    n = self._batch_size(pending[pos:pos + MAX_LINES_PER_REQUEST])
                    batch = pending[pos:pos + n]
                    pos += n
                    futures[pool.submit(self._ask_batch, batch)] = batch
                if not futures:
                    break
                done = next(as_completed(list(futures)))
                batch = futures.pop(done)
                try:
                    judged = done.result()
                except Exception as e:          # belt and braces: never raise out
                    log.error(f'Jev: unexpected {type(e).__name__} judging a batch; falling back')
                    judged = {}
                for nt, _, _ in batch:
                    if nt in judged:
                        results[nt] = judged[nt]
            if pos < len(pending):
                reason = self._disabled or ('deadline reached' if self._past_deadline() else 'stopped')
                self._count_fallback(len(pending) - pos, reason)

    @staticmethod
    def _request_chars(item):
        nt, qs, _ = item
        return _question_chars(qs) + len(nt) + 20

    def _batch_size(self, upcoming):
        """Lines for the next request: within the configured cap and the token
        budget, estimated from the real JSON size of each line's questions at
        the measured tokens per character once a response has come back
        (CHARS_PER_TOKEN, deliberately conservative, until then and as a
        floor)."""
        n = max(1, min(self.lines_per_request, MAX_LINES_PER_REQUEST, len(upcoming)))
        per_char = max(1.0 / CHARS_PER_TOKEN, self._tokens_per_char or 0.0)
        while n > 1 and sum(self._request_chars(x) for x in upcoming[:n]) * per_char > self.token_budget:
            n -= 1
        return n

    def _ask_batch(self, batch, depth=0):
        """One request for `batch` ((normalized text, questions, cached record
        or None) each). Returns {text: judgment} for the lines that came back
        well-formed. Fallback lines are counted, never raised. A 422 on a
        multi-line batch splits it."""
        if not batch:
            return {}
        state = {f'line_{i}': t for i, (t, _, _) in enumerate(batch)}
        questions = build_questions(range(len(batch)), {i: qs for i, (_, qs, _) in enumerate(batch)})
        t0 = self._time()
        try:
            data = self.client.system_one(state, questions)
        except JevAuthError as e:
            self._disable(f'auth error: {e}')
            self._count_fallback(len(batch), 'auth error (401)')
            return {}
        except JevRequestError as e:
            if len(batch) > 1 and depth < 6:
                log.warning(f'Jev: 422 on a {len(batch)}-line batch; splitting')
                half = len(batch) // 2
                out = self._ask_batch(batch[:half], depth + 1)
                out.update(self._ask_batch(batch[half:], depth + 1))
                return out
            log.warning(f'Jev: {e}')
            self._count_fallback(len(batch), 'request rejected (422)')
            with self._lock:
                self.stats['request_failures'] += 1
            return {}
        except JevError as e:
            log.warning(f'Jev: {type(e).__name__}: {e}')
            self._count_fallback(len(batch), f'{type(e).__name__}')
            with self._lock:
                self.stats['request_failures'] += 1
            return {}
        latency = self._time() - t0
        usage = data.get('usage') or {}
        in_tok = int(usage.get('input_tokens') or 0)
        out_tok = int(usage.get('output_tokens') or 0)
        with self._lock:
            self.stats['requests'] += 1
            self.stats['input_tokens'] += in_tok
            self.stats['output_tokens'] += out_tok
            self.stats['latency_total'] += latency
            self.stats['latency_max'] = max(self.stats['latency_max'], latency)
            self.stats['lines_asked'] += len(batch)
            for nt, qs, _ in batch:
                for q in qs:
                    self.stats['questions_asked'][q] += 1
                if 'hazard' in self.ask_set and 'hazard' not in qs:
                    self.stats['hazard_not_asked'] += 1
            chars = sum(self._request_chars(x) for x in batch)
            if in_tok and chars:
                per_char = in_tok / chars
                self._tokens_per_char = per_char if self._tokens_per_char is None \
                    else 0.7 * self._tokens_per_char + 0.3 * per_char
        model = data.get('model') or self.client.model
        if model != self.client.model:
            log.warning(f'Jev answered with model {model!r}, not the pinned {self.client.model!r}')
        answers = data['answers']
        out = {}
        for i, (nt, qs, prior) in enumerate(batch):
            judgment, rec_answers, bad = self._parse_line(answers, i, qs)
            if bad:
                # A malformed answer is a fallback for that question only; the
                # record is cached without it, so the line is not re-asked
                # forever for one bad field. (Cache never holds a bad answer.)
                self._count_fallback(len(bad), 'malformed answer')
            if not judgment:
                self._count_fallback(1, 'no usable answers')
                continue
            if VERIFY_HAZARDS_ALONE and len(batch) > 1 and self._needs_verification(nt, judgment):
                verified = self._verify_alone(nt, qs)
                if verified is None:
                    # the single-line request failed: keep nothing for this
                    # line (not cached), today's regex answers it this run
                    self._count_fallback(1, 'hazard verification failed')
                    continue
                if verified[0].get('hazard', {}).get('choice') != judgment.get('hazard', {}).get('choice'):
                    with self._lock:
                        self.stats['hazard_changed_on_verify'] += 1
                judgment, rec_answers = verified
            if prior is not None:
                judgment = {**judgment_from_record(prior), **judgment}
            out[nt] = judgment
            self._store(nt, rec_answers, qs, prior)
        return out

    def _parse_line(self, answers, i, questions=QUESTIONS):
        judgment, rec_answers, bad = {}, {}, []
        for q in questions:
            parsed = _parse_choice(answers.get(f'{q}_{i}'), _options_for(q))
            if parsed is None:
                bad.append(q)
                continue
            judgment[q] = parsed
            rec_answers[q] = {'c': parsed['choice'], 'p': round(parsed['confidence'], 4),
                              'pr': {k: round(v, 3) for k, v in parsed['probabilities'].items()
                                     if v >= 0.005}}
        return judgment, rec_answers, bad

    def _store(self, nt, rec_answers, asked=QUESTIONS, prior=None):
        """Cache this run's answers, merged over a cached record that was
        asked fewer questions. 'n' names every question the record was asked
        (a malformed answer is left out of 'a' but counts as asked, so it is
        not re-asked every run); records without it were asked all three."""
        key = judgment_key(nt, QUESTION_SET_VERSION, self.client.model)
        answers = dict((prior or {}).get('a') or {})
        answers.update(rec_answers)
        n = set(asked) | (record_questions(prior) if prior is not None else set())
        self.cache.put(key, {'k': key, 'm': self.client.model, 'q': QUESTION_SET_VERSION, 't': nt,
                             'n': [q for q in QUESTIONS if q in n], 'a': answers,
                             'ts': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')})
        with self._lock:
            self.stats['lines_judged'] += 1

    @staticmethod
    def _needs_verification(nt, judgment):
        hz = judgment.get('hazard', {}).get('choice')
        if hz in PEST_OR_SEWAGE_HAZARDS:
            return True
        return hz == 'none' and bool(STRONG_HAZARD_WORD_RE.search(nt))

    def _verify_alone(self, nt, questions=QUESTIONS):
        """Ask about one line by itself (the same questions it was asked in
        its batch). Returns (judgment, rec_answers) or None when the request
        failed or the answers were unusable."""
        with self._lock:
            self.stats['hazard_verified_alone'] += 1
        t0 = self._time()
        try:
            data = self.client.system_one({'line_0': nt}, build_questions([0], {0: questions}))
        except JevAuthError as e:
            self._disable(f'auth error: {e}')
            return None
        except JevError as e:
            log.warning(f'Jev: verification request failed: {type(e).__name__}: {e}')
            with self._lock:
                self.stats['request_failures'] += 1
            return None
        usage = data.get('usage') or {}
        with self._lock:
            self.stats['requests'] += 1
            self.stats['input_tokens'] += int(usage.get('input_tokens') or 0)
            self.stats['output_tokens'] += int(usage.get('output_tokens') or 0)
            latency = self._time() - t0
            self.stats['latency_total'] += latency
            self.stats['latency_max'] = max(self.stats['latency_max'], latency)
        judgment, rec_answers, bad = self._parse_line(data.get('answers') or {}, 0, questions)
        if bad:
            self._count_fallback(len(bad), 'malformed answer')
        return (judgment, rec_answers) if judgment else None

    def _disable(self, reason):
        with self._lock:
            if self._disabled is None:
                self._disabled = reason
                log.error(f'Jev disabled for the rest of this run: {reason}')


def _options_for(question):
    if question == 'category':
        return set(category_options())
    if question == 'hazard':
        return set(HAZARD_OPTIONS)
    return set(SUMMARY_PHRASES) | {SUMMARY_NO_MATCH}


def _parse_choice(answer, options):
    """Validate one choice answer against its option set. None if malformed."""
    if not isinstance(answer, dict) or answer.get('type') != 'choice':
        return None
    choice = answer.get('choice')
    if choice not in options:
        return None
    try:
        conf = float(answer.get('confidence'))
    except (TypeError, ValueError):
        return None
    if not (0.0 <= conf <= 1.0) or conf != conf:
        return None
    probs = answer.get('probabilities')
    if not isinstance(probs, dict):
        return None
    clean = {}
    for k, v in probs.items():
        try:
            clean[str(k)] = float(v)
        except (TypeError, ValueError):
            return None
    return {'choice': choice, 'confidence': conf, 'probabilities': clean}


# ─── PURE DECISIONS (no network, ever) ───────────────────────────────────────

def answer(judgment, question):
    """(choice, confidence) from a judgment, or (None, 0.0)."""
    if not judgment:
        return None, 0.0
    a = judgment.get(question)
    if not a:
        return None, 0.0
    return a.get('choice'), float(a.get('confidence') or 0.0)


def confident_answer(judgment, question, floors=None):
    """The choice when its confidence clears the floor, else None."""
    floors = CONFIDENCE_FLOORS if floors is None else floors
    choice, conf = answer(judgment, question)
    if choice is None or conf < floors.get(question, CONFIDENCE_FLOORS[question]):
        return None
    return choice


def _truncate(text):
    """Today's summary fallback: truncate if long."""
    return text[:45] + '...' if len(text) > 50 else text


def summary_level(hazard, phrase, category):
    """(severity, category) for a summary item from the code maps."""
    if hazard in SUMMARY_LEVEL_BY_HAZARD:
        return SUMMARY_LEVEL_BY_HAZARD[hazard]
    if phrase in SUMMARY_LEVEL_BY_PHRASE:
        return SUMMARY_LEVEL_BY_PHRASE[phrase]
    return SUMMARY_LEVEL_BY_CATEGORY.get(category, MAINT)


def chips_for(category, hazard, phrase=None):
    chips = set()
    if category in CHIP_BY_CATEGORY:
        chips.add(CHIP_BY_CATEGORY[category])
    if hazard in CHIP_BY_HAZARD:
        chips.add(CHIP_BY_HAZARD[hazard])
    if phrase in CHIP_BY_SUMMARY:
        chips.add(CHIP_BY_SUMMARY[phrase])
    return [c for c in CHIP_ORDER if c in chips]


def regex_reading(text):
    """Today's answers for one line, exactly as the pipeline computes them."""
    dp = _pipeline()
    cat, sev, _ = dp.classify_violation(text)
    items = dp.summarize_violations(text)
    item = items[0] if items else None
    return {
        'category': cat,
        'severity': sev,
        'forces_f': dp.has_active_pest_or_sewage(text),
        'summary': dp._paraphrase_violation(text),
        'summary_severity': item['severity'] if item else 'INFO',
        'summary_category': item['category'] if item else 'Maintenance',
        'chips': dp.detect_infractions(text),
    }


def decide(text, judgment=None, source_severity=None, floors=None, use=None, forcing=None):
    """Read one violation line. Pure: never makes a request.

    text:            the exact slice the pipeline classifies
    judgment:        Jev's answers for this text (from JevReader.judge_texts), or None
    source_severity: a tier the source states (Boston viol_level, Seattle
                     RED/BLUE, demerit bands ...); always wins
    use:             which questions Jev may decide (default: all three);
                     pass an empty set for shadow/off behaviour
    forcing:         the set of hazards that force an F (default F_FORCING_HAZARDS);
                     the shadow report uses it to cost out the alternatives

    Returns a dict with the final reading plus both sides ('regex', 'jev')
    and which side was used per question.
    """
    dp = _pipeline()
    floors = CONFIDENCE_FLOORS if floors is None else floors
    use = set(QUESTIONS) if use is None else set(use)
    reg = regex_reading(text)
    jev = {q: answer(judgment, q) for q in QUESTIONS}
    used = {}

    jcat = confident_answer(judgment, 'category', floors) if 'category' in use else None
    category = jcat or reg['category']
    used['category'] = 'jev' if jcat else 'regex'

    marker = parse_tier_marker(text)
    if source_severity:
        severity, tier_from = source_severity, 'source'
    elif marker:
        severity, tier_from = marker, 'marker'
    else:
        severity, tier_from = dp.SEVERITY_MAP.get(category, 'core'), 'category'

    forcing = F_FORCING_HAZARDS if forcing is None else forcing
    jhaz = confident_answer(judgment, 'hazard', floors) if 'hazard' in use else None
    used['hazard'] = 'jev' if jhaz else 'regex'
    if ('hazard' in use and judgment and 'hazard' not in judgment
            and not hazard_question_applies(text)):
        # not asked: the line names no pest, sewage or entry word and the
        # regex reads no F in it. Jev answered `none` on 80% of such lines
        # and something else with confidence on 3% (2026-12-06), so the
        # code answers `none` for it, the way Jev usually does.
        jhaz, used['hazard'] = 'none', 'not_asked'
    unnamed_vermin = jhaz == 'vermin_observed' and not names_vermin(text)
    if unnamed_vermin:
        jhaz, used['hazard'] = None, 'unnamed_vermin'   # today's regex answers the line
    elif (jhaz in forcing and not reg['forces_f']
          and answer(judgment, 'hazard')[1] < F_ADDING_HAZARD_FLOOR):
        jhaz, used['hazard'] = None, 'regex'            # too unsure to add an F
    cited = cited_pest_item(text) if use & {'hazard', 'summary'} else None
    if 'hazard' in use and cited:
        jhaz, used['hazard'] = cited, 'cited_item'
    forces_f = (jhaz in forcing) if jhaz else reg['forces_f']

    jsum = confident_answer(judgment, 'summary', floors) if 'summary' in use else None
    title_phrase = form_title_phrase(text) if 'summary' in use else None
    if 'summary' in use and cited:
        summary, jsum = CITED_ITEM_PHRASES[cited], None
        used['summary'] = 'cited_item'
    elif title_phrase and (jsum is None or jsum == SUMMARY_NO_MATCH):
        summary, jsum = title_phrase, None
        used['summary'] = 'form_title'
    elif jsum:
        summary = _truncate(text) if jsum == SUMMARY_NO_MATCH else jsum
        used['summary'] = 'jev'
    else:
        summary = reg['summary']
        used['summary'] = 'regex'
    needed = HAZARD_REQUIRED_BY_PHRASE.get(summary)
    if needed and ((jhaz and jhaz != needed) or (unnamed_vermin and needed == 'vermin_observed')):
        summary = _truncate(text)
        used['summary'] = 'hazard_override'
        jsum = None
    # a phrase read too widely ('No pest control records' for a grease trap
    # report, 'Gaps/Openings' for a cooler gasket) is named for what it is
    fixed = dp.summary_phrase_fix(summary, text)
    if fixed:
        summary, jsum = fixed, None
        used['summary'] = 'phrase_guard'

    any_jev = any(v in ('jev', 'form_title', 'cited_item', 'not_asked', 'phrase_guard') for v in used.values())
    if any_jev:
        phrase = jsum if (jsum and jsum != SUMMARY_NO_MATCH) else (summary if summary in SUMMARY_LEVEL_BY_PHRASE else None)
        sum_sev, sum_cat = summary_level(jhaz, phrase, category)
        chips = chips_for(category, jhaz, phrase)
    else:
        sum_sev, sum_cat, chips = reg['summary_severity'], reg['summary_category'], reg['chips']

    return {
        'text': text,
        'category': category,
        'severity': severity,
        'tier_from': tier_from,
        'tier_marker': marker,
        'forces_f': bool(forces_f),
        'hazard': jhaz,
        'summary': summary,
        'summary_severity': sum_sev,
        'summary_category': sum_cat,
        'chips': chips,
        'used': used,
        'regex': reg,
        'jev': {q: {'choice': c, 'confidence': p} for q, (c, p) in jev.items()},
    }


# -- pipeline-shaped helpers --------------------------------------------------

def _lines(texts_or_joined):
    if isinstance(texts_or_joined, str):
        return [p for p in texts_or_joined.split('|||') if p.strip()]
    return [str(t) for t in texts_or_joined if t]


def _lookup(judgments, text):
    return (judgments or {}).get(normalize_text(text))


def classify_violation(text, judgments=None, source_severity=None, floors=None, use=None):
    """(category, severity, text): the shape classify_violation returns."""
    if not text:
        return ('unclassified', source_severity or 'core', text)
    d = decide(text, _lookup(judgments, text), source_severity, floors, use)
    return (d['category'], d['severity'], text)


def has_active_pest_or_sewage(texts_or_joined, judgments=None, floors=None, use=None):
    """True when any line forces an F. With no Jev decisions in play this is
    exactly today's regex over the joined text."""
    use = set(QUESTIONS) if use is None else set(use)
    joined = texts_or_joined if isinstance(texts_or_joined, str) else '|||'.join(_lines(texts_or_joined))
    if 'hazard' not in use or not judgments:
        return _pipeline().has_active_pest_or_sewage(joined)
    return any(decide(t, _lookup(judgments, t), None, floors, use)['forces_f'] for t in _lines(joined))


def detect_infractions(texts_or_joined, judgments=None, floors=None, use=None):
    """Chips, in today's order."""
    use = set(QUESTIONS) if use is None else set(use)
    joined = texts_or_joined if isinstance(texts_or_joined, str) else '|||'.join(_lines(texts_or_joined))
    if not use or not judgments:
        return _pipeline().detect_infractions(joined)
    chips = set()
    for t in _lines(joined):
        chips.update(decide(t, _lookup(judgments, t), None, floors, use)['chips'])
    return [c for c in CHIP_ORDER if c in chips]


def summarize_violations(texts_or_joined, judgments=None, floors=None, use=None):
    """List of {text, verbatim, severity, category}, CRITICAL first, deduped
    by summary text, max 5: the shape summarize_violations returns."""
    use = set(QUESTIONS) if use is None else set(use)
    joined = texts_or_joined if isinstance(texts_or_joined, str) else '|||'.join(_lines(texts_or_joined))
    if not use or not judgments:
        return _pipeline().summarize_violations(joined)
    items = []
    for raw in _lines(joined):
        clean_raw = re.sub(r'^\d+\.\s*', '', raw).strip()
        if len(clean_raw) < 5:
            continue
        # The judgment is cached under the line as stored ("7. Adequate
        # handwashing ..."); the item number is only dropped for display.
        d = decide(clean_raw, _lookup(judgments, raw) or _lookup(judgments, clean_raw), None, floors, use)
        items.append({'text': _pipeline().display_summary_text(d['summary']), 'verbatim': clean_raw,
                      'severity': d['summary_severity'], 'category': d['summary_category']})
    order = {'CRITICAL': 3, 'WARNING': 2, 'INFO': 1}
    items.sort(key=lambda s: order.get(s['severity'], 0), reverse=True)
    seen, unique = set(), []
    for s in items:
        if s['text'] not in seen:
            seen.add(s['text'])
            unique.append(s)
    return unique[:5]


# ─── PIPELINE PASS (phase 2) ─────────────────────────────────────────────────
# Where a source's stored risk_score comes from, and where its per-line tier
# comes from. Read off the fetchers and verified against the committed seeds
# (docs/jev-shadow-report.md, "Where the score is re-scored"): for every
# "computed" source calc_risk_score over the stored tiers reproduces the
# stored risk_score on 95% or more of inspections. Jev's category may move
# points only on computed sources; a source-stated tier never moves.

SCORE_FROM_TIERS_SOURCES = frozenset({
    'Chicago Open Data', 'NYC Open Data', 'DataSF', 'Houston Health Dept',
    'Cincinnati Open Data', 'Delaware Open Data', 'Montgomery County Open Data',
    # New York City's school cafeterias (2026-12-28): the same department,
    # codes and sentences as its restaurant file, and no score published.
    'NYC Health Department (school cafeterias)',
})
# Computed from tiers the SOURCE stated (levels, demerit bands): the score is
# a function of the stored tiers, but Jev's category must not move them.
SOURCE_TIER_SCORE_SOURCES = frozenset({
    'Boston Open Data', 'Detroit Open Data',
    # 2026-11 expansion: no official score, risk computed from the tiers the
    # source states per line (LDH Critical/Non-Critical, Maricopa's and
    # Pima's Priority / Priority Foundation / Core tags).
    'Louisiana LDH', 'Maricopa County Environmental Services',
    'Pima County Health Department',
    # The Hedgerow portals of 2026-11-30: no score published, risk computed
    # from the severity stated on each citation.
    'District Health Department #10 (MI)', 'Monroe County Health Department (MI)',
    'City of Bloomington Environmental Health (MN)',
    'Nevada County Environmental Health (CA)',
    # Marion County IN (Indianapolis, 2026-12-03): no score published; the
    # department's Priority / Priority Foundation / Core on each citation.
    'Marion County Public Health (IN)',
    # Arkansas and Rhode Island (2026-12-03): no score published; each cited
    # Food Code provision or form item at its FDA form item's usual tier.
    'Arkansas Department of Health', 'Rhode Island Department of Health',
    # Paragon Inspections Online: risk computed from each line's printed
    # tier (Montana's Risk Factor/Intervention, Kansas City's Critical);
    # Flathead's is then capped by the county's letter band.
    'Missoula Public Health', 'Gallatin City-County Health Department',
    'Flathead City-County Health Department', 'Kansas City MO Health Department',
    'Platte County Health Department', 'Clay County Public Health Center',
    'Eastern Idaho Public Health',
    'Central District Health Department (NE)',
    'North Dakota Health & Human Services',
    'Southeastern Idaho Public Health',
    'Weber-Morgan Health Department',
    'Macomb County Health Department',
    'Jefferson County Public Health (CO)',
    'Pinal County Environmental Health (AZ)',
    # Suffolk County NY (2026-12-13): no score published; each cited county
    # sanitary code section at the usual tier of its FDA form item, each
    # item once (the fetcher's count, never recomputed from the lines).
    'Suffolk County Department of Health Services',
    # Davis County UT (2026-12-14): no score published; an entry marked
    # MAJOR is priority, any other entry on a risk factor item priority
    # foundation, the rest core, each form item once (the fetcher's count).
    'Davis County Health Department (UT)',
    # Tippecanoe County IN (2026-12-14): no score published; the county's
    # own Priority / Priority Foundation / Core counts of each visit.
    'Tippecanoe County Health Department (IN)',
    # Vanderburgh County IN (2026-12-14): no score published; the tier the
    # county prints on each finding (P / Pf / C), 100 - 5P - 2PF - C.
    'Vanderburgh County Health Department (IN)',
    # Monmouth County NJ (2026-12-14): no score published; each item of New
    # Jersey's form F-35 marked or written up takes the usual tier of the
    # FDA form item it stands for, each item once, capped by the county's
    # evaluation (the fetcher's count, never recomputed from the lines).
    'Monmouth County NJ Health Department',
    # Monroe County IN (2026-12-14): no score published; the county's own
    # Priority / Priority Foundation / Core counts of each visit (no lines).
    'Monroe County Health Department (IN)',
    # Erie County PA (2026-12-24): no score published; the county's counts
    # of risk factor (priority) and other (core) violations per visit, no
    # lines.
    'Erie County Department of Health (PA)',
    # Porter County IN (2026-12-14): no score published; the tier the county
    # prints on each cited row (P / PF / C), each section once,
    # 100 - 5P - 2PF - C.
    'Porter County Health Department (IN)',
    # Hendricks County IN (2026-12-14): no score published; the tier the
    # county prints on each cited provision (P / Pf / C), each form item and
    # section once at its most severe, 100 - 5P - 2PF - C.
    'Hendricks County Health Department (IN)',
    # Floyd County IN (2026-12-14): no score published; the tier the county
    # prints on each citation of its report PDF (P / PF / Core; a 2025
    # report's citation takes its form item's usual tier, in the fetcher),
    # each form item and section once at its most severe, 100 - 5P - 2PF - C.
    'Floyd County Health Department (IN)',
    'Morgan County Health Department (IN)',
    # Allen County IN (2026-12-27): no score published; each cited form item
    # takes its usual tier (as Floyd's 2025 reports), once, 100 - 5P - 2PF - C.
    'Allen County Department of Health (IN)',
    'Boone County Health Department (IN)',
    # Adair County MO (2026-12-21): no score published; the department's
    # Critical / Non-Critical heading on each line (priority / core), each
    # Food Code section once, 100 - 5P - C.
    'Adair County MO Health Department',
    'Polk County Health Center (MO)',
    'Laclede County Health Department (MO)',
    'Stone County Health Department (MO)',
    'Perry County Health Department (MO)',
    'Lincoln County Health Department (MO)',
    'Champaign-Urbana Public Health District',
    'McHenry County Department of Health (IL)',
    'Grundy County Health Department (MO)',
    # Allegheny County PA (2026-12-22): the county rates each violation High,
    # Medium or Low risk on its report PDF; each category counts once per
    # risk, 100 - 5H - 2M - L, and the placard caps (Consumer Alert 79,
    # Ordered to Close 65): never re-tiered or re-scored.
    'Allegheny County Health Department', 'Columbus Public Health', 'Erie County Department of Health (NY)',
    # YourFoodSafety Ohio counties (2026-12-22): the county marks each cited
    # section critical or not (priority / core), each section once,
    # 100 - 5P - C: never re-tiered or re-scored.
    'Mahoning County Public Health (OH)',
    'Greene County Public Health (OH)',
    'Sandusky County Health Department (OH)',
    'Mercer County Health District (OH)',
    'Ashland County Health Department (OH)',
    'Hocking County Health Department (OH)',
    # Iowa (2026-12-14): the state's old site (frozen 2026-10-14) publishes
    # no score; the P / PF / C each report prints on each cited provision,
    # each item and section once at its most severe, 100 - 5P - 2PF - C.
    'Iowa Department of Inspections, Appeals, and Licensing',
    # Wyoming Department of Agriculture (2026-12-21): no score published;
    # the state's C / NC on each cited item (C at the item's usual FDA form
    # tier, priority or priority foundation; NC core), each item once,
    # 100 - 5P - 2PF - C, in the fetcher.
    'Wyoming Department of Agriculture',
    # Alaska DEC (2026-12-24): no score and no tier published; each cited
    # item of the state's 50-item form takes the usual tier of the FDA form
    # item it stands for, each item once, 100 - 5P - 2PF - C, in the fetcher.
    'Alaska Department of Environmental Conservation',
    # Nebraska Agriculture (2026-12-28): no score published; the report's own
    # Priority / Priority Foundation / Core on each finding, each item once
    # at its worst, 100 - 5P - 2PF - C, in the fetcher.
    'Nebraska Department of Agriculture',
    # Michigan Agriculture (MiSafe, 2026-12-24): the department's Priority /
    # Priority Foundation / Core on each cited section, each section once,
    # 100 - 5P - 2PF - C, in the fetcher.
    'Michigan Department of Agriculture and Rural Development',
    # Colorado: CDPHE prints the state's Priority / Priority Foundation /
    # Core designation on every line, and Pueblo's and Mesa County's lines
    # cite the same library's section, which carries it (the pipeline's
    # _co_line_tier). These names end in MHD_SOURCE_SUFFIX and their portals
    # publish demerits, so without the entry they would read as 'computed'.
    # El Paso County prints the designation after each provision's title.
    # The other Colorado portals (Douglas, Adams, Arapahoe, Larimer, Weld,
    # Broomfield) mostly write the form's item number alone, and those lines
    # take the tier the state's lines usually carry under that item
    # (_co_item_tier). Either way the tier comes from the state's form, and
    # a category must never move it: measured 2026-11-25 on the lines that
    # state their tier, SEVERITY_MAP[Jev's category] matches the state's
    # tier on 42-56% of lines (keywords 37-41%, the form item 86-92%).
    'Colorado CDPHE Health Dept', 'Pueblo County Health Dept', 'Mesa County Health Dept',
    'El Paso County CO Health Dept', 'Douglas County CO Health Dept', 'Adams County Health Dept',
    'Arapahoe County Health Dept', 'Larimer County Health Dept', 'Weld County Health Dept',
    'Broomfield Health Dept',
    # Boulder County (Socrata, 2026-11-30): the same statewide form and
    # library; the designation, section or form item fixes the tier.
    'Boulder County Public Health',
    'Anne Arundel County Department of Health',
    # Sonoma County, CA: no score; risk computed from the county's own
    # MAJ / MIN status on every cited item (MIN split by the form's risk
    # factor / good retail practice sections), capped by the placard rule.
    'Sonoma County Environmental Health',
    # Mendocino County, CA: the same rule on the Severity its reports print.
    'Mendocino County Environmental Health',
    # San Joaquin County, CA (2026-12-24): the same rule on the Major /
    # Minor line its reports print under each cited item; Solano County, CA:
    # the county's page lists major violations only, 5 points an item.
    'San Joaquin County Environmental Health Department',
    'Solano County Environmental Health',
    # Stanislaus County, CA: the department's Major mark and the state form's
    # item for the section each correction cites, scored by the fetcher.
    'Stanislaus County Department of Environmental Resources',
    # Columbia / Boone County, MO: the Food Code tier of the section cited.
    'Columbia/Boone County Public Health',
    # Pennsylvania (2026-11-29): no score anywhere. The Department of
    # Agriculture's lines cite the Food Code provision, whose tier the
    # pipeline reads from the Colorado state library's table (_pa_code_tier);
    # Philadelphia's and Montgomery County's lines name the FDA form item,
    # which takes that item's usual tier (fda2013_item_tier, CO_ITEM_TIERS).
    'Pennsylvania Dept of Agriculture', 'Philadelphia Dept of Public Health',
    'Montgomery County Office of Public Health',
    'Madison County IN Health Department',
    # Marin County, CA (2026-11-30): no score; the county's major flag on
    # every cited section (minor split by the CalCode section), placard caps.
    'Marin County Environmental Health Services',
    # Cambridge MA: no score; the Food Code designation the city prints after
    # each cited provision. Berkeley CA: no score and no text; the city's
    # major / minor flag per risk factor.
    'Cambridge Inspectional Services', 'City of Berkeley Environmental Health',
    # Salt Lake County, UT: the county's '*' / '**' marks on every cited code.
    'Salt Lake County Health Department',
    # Oklahoma and Mississippi (2026-11-30): no score and no inspector text;
    # each cited state form item takes the usual tier of the FDA form item it
    # corresponds to (OK_ITEMS, MS_ITEMS), Mississippi capped by its letter.
    'Oklahoma State Department of Health', 'Mississippi State Department of Health',
    # Michigan counties on Sword Solutions (2026-11-30): the county's own
    # P / F / C flag on every cited line; no score published.
    'Oakland County Health Division', 'Wayne County Public Health Division',
    'Washtenaw County Health Department', 'Livingston County Health Department',
    'Public Health Muskegon County', 'Allegan County Health Department',
    'Grand Traverse County Health Department', 'Marquette County Health Department',
    # Lake County, IL (2026-11-30): the county prints P / PF / C on every
    # cited provision of its report; no score published.
    'Lake County IL Health Department',
    # Kankakee County, IL (2026-12-06): the same vendor's report, the
    # county's P / PF / C on every cited provision; no score published.
    'Kankakee County IL Health Department',
    # Maine and Southwest District Health ID (2026-12-03): no score; the
    # state's critical mark / the severity each citation states.
    'Maine CDC Health Inspection Program', 'Southwest District Health (ID)',
    'Lincoln-Lancaster County Health Department', 'Kent County Health Department (MI)',
    # Houston's Hedgerow portal (2026-12-27): no score; the department's
    # Priority / Priority Foundation / Core on each citation.
    'Houston Health Department',
    'Barry-Eaton District Health Department (MI)', 'Calhoun County Public Health Department (MI)',
    'District Health Department #4 (MI)', 'Jackson County Health Department (MI)',
    'Branch-Hillsdale-St. Joseph Community Health Agency (MI)',
    # Florida FDACS (2026-12-22): no score; the P / Pf printed beside each
    # cited item of the report (else core), each item once.
    'Florida Department of Agriculture and Consumer Services',
    # Baltimore City MD (2026-12-06): no score; the report's critical items
    # (priority) and good retail items (core), each item once.
    'Baltimore City Health Department',
    # New York Agriculture and Markets (2026-12-28): no score; the form's
    # critical items 01-08 (priority) and general items 09-16 (core), each
    # item once, capped by the state's letter.
    'New York State Department of Agriculture and Markets',
    # Ventura County CA (2026-12-03): no score; each line's degree (4 major,
    # 3 minor).
    'Ventura County Environmental Health Division',
    # Springfield-Greene County MO (2026-12-03): no score; the department's
    # priority / nonpriority split of each observation.
    'Springfield-Greene County Health Department',
    # Camden County, NJ (2026-11-30): no score; each cited New Jersey form
    # item takes the usual tier of its FDA form item (CAM_ITEM_FDA), capped
    # by the county's Evaluation.
    'Camden County NJ Department of Health',
    # Sussex County, NJ (2026-12-28): the same New Jersey form, read as
    # Camden's.
    'Sussex County NJ Department of Environmental and Public Health Services',
    # Burlington County, NJ (2026-12-28): the same form items from the
    # county's own report PDFs, graded as Camden's.
    'Burlington County NJ Health Department',
    # Gloucester County, NJ (2026-12-28): the same form items from the
    # county's Tyler portal reports, graded as Camden's.
    'Gloucester County NJ Department of Health',
    # Fairfax County VA (2026-12-10): no score; each report lists its cited
    # provisions under the department's Priority / Priority Foundation /
    # Core headings, each form item once (_ffx_fill).
    'Fairfax County Open Data',
})
# Sources whose per-line tier is stated by the source (a level, points, a
# demerit band, a critical flag).
SOURCE_TIER_SOURCES = frozenset({
    'Boston Open Data', 'Detroit Open Data', 'Minneapolis Open Data', 'LA County Open Data',
    'Wake County Open Data', 'King County Open Data', 'Southern Nevada Health District',
    'Richardson Health Dept', 'NYS Department of Health',
    # Orange County's printable tags every item MAJ / MIN / OUT (OC_TAG_SEVERITY).
    'Orange County Health Care Agency',
    # Pasadena CA (2026-12-28): the city's own 0-100 score and the MAJ / MIN /
    # OUT mark its report prints on each item: never re-tiered or re-scored.
    'Pasadena Public Health Department',
    # Omaha: the inspector's own P/PF/C totals score the inspection. Its name
    # ends in MHD_SOURCE_SUFFIX but it is not a MyHealthDepartment county, so
    # without this entry score_policy would let a re-tier re-score it.
    'Douglas County Health Dept',
    # The county's critical (Santa Clara) and major (San Diego) flags anchor
    # every line's tier (_scc_violation, _sd_violation).
    'Santa Clara County Open Data', 'San Diego County DEH',
    # 2026-11 expansion sources that state each line's tier: Georgia's
    # (p)/(pf)/(c) citation suffixes, Louisiana's Critical / Non-Critical
    # items, Maricopa's and Harris County's Priority / Priority Foundation /
    # Core tags, the Hedgerow portals' per-citation severity (Pima County,
    # Lubbock, Mesquite; Wichita Falls prints it on the citation or as the
    # (P)/(PF)/(C) of the checklist category).
    'Georgia DPH', 'Louisiana LDH', 'Maricopa County Environmental Services',
    'Harris County Public Health', 'Pima County Health Department',
    'Lubbock Environmental Health', 'Mesquite Environmental Health',
    'Wichita Falls Environmental Health',
    'District Health Department #10 (MI)', 'Monroe County Health Department (MI)',
    'City of Bloomington Environmental Health (MN)',
    'Nevada County Environmental Health (CA)',
    # Marion County IN (Indianapolis, 2026-12-03): no score published; the
    # department's Priority / Priority Foundation / Core on each citation.
    'Marion County Public Health (IN)',
    # Arkansas and Rhode Island (2026-12-03): no score published; each cited
    # Food Code provision or form item at its FDA form item's usual tier.
    'Arkansas Department of Health', 'Rhode Island Department of Health',
    # Paragon Inspections Online prints every line's tier (Risk Factor/
    # Intervention or Critical versus the rest).
    'Missoula Public Health', 'Gallatin City-County Health Department',
    'Flathead City-County Health Department', 'Kansas City MO Health Department',
    'Platte County Health Department', 'Clay County Public Health Center',
    'Eastern Idaho Public Health',
    'Central District Health Department (NE)',
    'South Dakota Department of Health', 'North Dakota Health & Human Services',
    'Southeastern Idaho Public Health',
    'Weber-Morgan Health Department',
    'Macomb County Health Department',
    'Jefferson County Public Health (CO)',
    'Pinal County Environmental Health (AZ)',
    'Davis County Health Department (UT)',
    # Colorado's state designation, printed by CDPHE and carried by the
    # cited section on Pueblo's and Mesa County's lines, printed in brackets
    # on El Paso County's, and read off the form's item number on the lines
    # of the other Colorado portals that state nothing.
    'Colorado CDPHE Health Dept', 'Pueblo County Health Dept', 'Mesa County Health Dept',
    'El Paso County CO Health Dept', 'Douglas County CO Health Dept', 'Adams County Health Dept',
    'Arapahoe County Health Dept', 'Larimer County Health Dept', 'Weld County Health Dept',
    'Broomfield Health Dept',
    # McKinney's per-item TX form points (3 priority / 2 priority foundation
    # / 1 core) are the city's own tiers, and its risk_score is the TX form
    # score (100 - the city's demerit total, kept in original_score), an
    # official number like Richardson's: never re-scored.
    'McKinney Health Inspections',
    # Accela EnvisionConnect portals: Snohomish County's Washington form
    # marks items 1-27 red (its points are the county's score, like King
    # County's) and Anchorage marks each line critical or not under its own
    # 0-100 score: never re-tiered or re-scored.
    'Snohomish County Health Department', 'Anchorage Health Department',
    # Kitsap County WA (2026-12-14): Washington's points recovered from the
    # district's score, each line red (priority) or blue (core) as printed.
    'Kitsap Public Health District',
    # Tacoma-Pierce County WA (2026-12-24): Washington's points from each
    # report, each line red (priority) or blue (core) by its form item.
    'Tacoma-Pierce County Health Department',
    # Thurston County WA: the county's own red and blue points; a line is red
    # (priority) or blue (core) by its form item.
    'Thurston County Public Health & Social Services',
    # Spokane County WA: Washington's fixed points for each form item the
    # district's report lists; a line is red (priority) or blue (core) by its item.
    'Spokane Regional Health District',
    # Sioux Falls: the city's own 0-100 score and a critical flag per line.
    'Sioux Falls Health Department',
    # Jefferson County AL (Birmingham, 2026-12-06): the county's own 0-100
    # score and its critical mark per line.
    'Jefferson County AL Department of Health',
    # Kentucky (2026-12-03): the state's official 0-100 score; each cited
    # food-form item only carries its FDA form tier as a label.
    'Kentucky local health departments',
    # Louisville (2026-12-10): the department's official 0-100 score; the
    # lines of a failed inspection carry its critical Y / N as a label.
    'Louisville Metro Open Data',
    # Alameda County (its Hedgerow portal): the county's own 0-100 score and
    # its Major / Minor mark on a citation: never re-tiered or re-scored.
    'Alameda County Environmental Health',
    # Fort Worth and Frisco (MyHealthDepartment): the same Texas form. The
    # portal's score is the form's demerit total and each line's tier is its
    # form item's weight (items 1-20 three points, 21-33 two, 34-47 one;
    # the pipeline's _tx_form_tier). Until 2026-11-27 both were scored
    # 100 - 5P - 2PF - C on keyword tiers: 611 F's on totals the cities pass.
    'Fort Worth Health Dept', 'Frisco Health Dept',
    # Garland's violations table carries each cited item's TX form points
    # (3 / 2 / 1, the city's tiers) and its risk_score is the city's
    # official 0-100 score, which those points reproduce: never re-scored.
    'Garland Health Inspections',
    # University Park TX (2026-12-10): Dallas County's Texas form, posted by
    # the town as one PDF per inspection. Each cited item carries its form
    # weight (3 / 2 / 1) and the county's demerit total is the score (100 -
    # demerits), which those weights reproduce: never re-tiered or re-scored.
    'Dallas County HHS (University Park)',
    # Bell County and Victoria County TX (2026-12-11): each county's weekly
    # report lists every inspection with its score and the cited form items'
    # points (Texas form 3 / 2 / 1, or the FDA form's 2 / 1 on Bell's 2026
    # reports); the county's score is shipped and those points reproduce it:
    # never re-tiered or re-scored.
    'Bell County Public Health District',
    'Victoria County Public Health Department',
    # San Patricio County TX (2026-12-12): the same report, monthly.
    'San Patricio County Public Health Department',
    # Brazos County TX (2026-12-11): each report marks the cited TX-form
    # items with their 3 / 2 / 1 points, which add up to 100 minus the
    # district's score: never re-tiered or re-scored.
    'Brazos County Health District',
    # Midland TX (2026-12-12): the department's Inspect2Go reports, the
    # same Texas form as Brazos, its cited points adding up to 100 minus
    # the score, with the inspector's words by item: never re-tiered or
    # re-scored.
    'Midland Health Department',
    # San Antonio since Metro Health's platform move (2026-12-24): the city's
    # score, and the Texas form's item weights as each line's tier (lines
    # read before then, from the old portal, keep the tiers they have).
    'San Antonio Metro Health',
    # Burleson TX (2026-12-12): the city's report prints its own score and
    # the inspector's words under each item written about; the item's form
    # weight only labels a line: never re-tiered or re-scored.
    'City of Burleson Environmental Services',
    # Anna TX (2026-12-12): the same portal and report as Burleson's.
    'City of Anna Health Services',
    # Fredericksburg / Gillespie County TX (2026-12-12): each summary page
    # prints the county's score and the TX-form items' demerits, which add
    # up to 100 minus it; the form weight only labels a line: never
    # re-tiered or re-scored.
    'Gillespie County Health Division',
    # InstantInspector (2026-12-24): the town's own 0-100 score and the Texas
    # form heading each item sits under (INSI_CLIENTS in the pipeline)
    'Town of Little Elm Health Inspections', 'City of Pilot Point Health Inspections',
    'City of Sachse Health Inspections', 'City of Justin Health Inspections',
    'Fannin County Health Inspections',
    # Huntsville TX (2026-12-12): the city's monthly lists print its own
    # 0-100 score beside the inspector's findings; a keyword tier only
    # labels a line: never re-tiered or re-scored.
    'City of Huntsville Health Inspections',
    # Hardin County TX (2026-12-12): the county's monthly reports print its
    # own 0-100 score beside the inspector's findings; a keyword tier only
    # labels a line: never re-tiered or re-scored.
    'Hardin County Health Services',
    # Sealy TX (2026-12-12): the city's weekly press releases print its own
    # 0-100 score beside the inspector's findings; a keyword tier only
    # labels a line: never re-tiered or re-scored.
    'City of Sealy Health Inspections',
    # Sugar Land TX (2026-12-11): the city's quarterly table prints its own
    # 0-100 score beside the cited sections; the Food Code tier only labels
    # a line: never re-tiered or re-scored.
    'City of Sugar Land Environmental Health',
    # Beaumont TX (2026-12-11): the city's report marks each cited TX-form
    # item under its 3 / 2 / 1 point section and its score is 100 minus
    # those points: never re-tiered or re-scored.
    'City of Beaumont Environmental Health',
    # Washoe County NV (2026-12-11): Northern Nevada Public Health's report
    # PDFs state the critical count and the form items marked out; the
    # fetcher scores them (5 per critical item, 2 per other risk factor, 1
    # per good-retail item) and caps on the county's rating: never re-tiered
    # or re-scored.
    'Northern Nevada Public Health (Washoe County)',
    # Denver CO (2026-12-12): the department's report PDFs mark each cited
    # sub-item of the city's form and star the citations that are foodborne
    # illness risk factors; the fetcher scores them (5 per starred citation,
    # 2 per other critical sub-item, 1 per non-critical one) and caps a
    # closure: never re-tiered or re-scored.
    'Denver Department of Public Health & Environment',
    # Madison / Dane County WI (2026-12-12): each row cites its Wisconsin
    # Food Code section, whose Food Code tier the fetcher takes (else the
    # form category's); each title counts once and a licence suspension
    # caps: never re-tiered or re-scored.
    'Public Health Madison & Dane County (WI)',
    # Jefferson County CO (2026-12-12): every cited row of the county's
    # inspection page states Colorado's Priority / Priority Foundation /
    # Core designation; the fetcher counts each form item once at its most
    # severe row and caps a closure: never re-tiered or re-scored.
    'Jefferson County Public Health (CO)',
    # Pinal County AZ (2026-12-13): every citation on the county's
    # inspection page prints the Food Code's Priority / Priority Foundation
    # / Core tier; the fetcher counts each form item once at its most
    # severe citation and caps on the county's rating: never re-tiered or
    # re-scored.
    'Pinal County Environmental Health (AZ)',
    # Suffolk County NY (2026-12-13): the county's yearly violation tables
    # cite a sanitary code section on every row; the fetcher maps it to the
    # county form's item and that item's FDA form item, counts each item
    # once at its usual tier and ships permit, posting and other-law
    # paragraphs as notes: never re-tiered or re-scored.
    'Suffolk County Department of Health Services',
    # Davis County UT (2026-12-14): the department's report marks an entry
    # MAJOR and stars a risk factor's standard sentence; the fetcher counts
    # each form item once at its most severe entry and caps a suspended
    # permit: never re-tiered or re-scored.
    'Davis County Health Department (UT)',
    # Tippecanoe County IN (2026-12-14): the county counts each visit's
    # Priority / Priority Foundation / Core rows and the fetcher hands those
    # counts to the rows in the order of their form item's usual tier, so a
    # visit's lines add up to the county's counts: never re-tiered or
    # re-scored.
    'Tippecanoe County Health Department (IN)',
    # Vanderburgh County IN (2026-12-14): the county prints P / Pf / C on
    # each finding of its weekly report; a blank tier takes the keyword
    # tier once, in the fetcher: never re-tiered or re-scored.
    'Vanderburgh County Health Department (IN)',
    # Monmouth County NJ (2026-12-14): each F-35 item marked or written up
    # at its FDA form item's usual tier, each item once (_monm_grade); a
    # scanned report ships the county's rating alone: never re-tiered or
    # re-scored.
    'Monmouth County NJ Health Department',
    # Monroe County IN (2026-12-14): the county's own Priority / Priority
    # Foundation / Core counts of each visit, no finding published: never
    # re-scored.
    'Monroe County Health Department (IN)',
    # Erie County PA (2026-12-24): the county's counts of risk factor and
    # other violations per visit, no finding published: never re-scored.
    'Erie County Department of Health (PA)',
    # Porter County IN (2026-12-14): the county prints P / PF / C on each
    # cited row of its monthly report; a blank tier takes the keyword tier
    # once, in the fetcher: never re-tiered or re-scored.
    'Porter County Health Department (IN)',
    # Hendricks County IN (2026-12-14): the county prints P / Pf / C on each
    # cited provision of its report PDF: never re-tiered or re-scored.
    'Hendricks County Health Department (IN)',
    # Floyd County IN (2026-12-14): the county prints P / PF / Core on each
    # citation of its report PDF: never re-tiered or re-scored.
    'Floyd County Health Department (IN)',
    'Morgan County Health Department (IN)',
    # Allen County IN (2026-12-27): each form item's usual tier, in the
    # fetcher: never re-tiered or re-scored.
    'Allen County Department of Health (IN)',
    'Boone County Health Department (IN)',
    # Adair County MO (2026-12-21): the department's Critical /
    # Non-Critical heading: never re-tiered or re-scored.
    'Adair County MO Health Department',
    'Polk County Health Center (MO)',
    'Laclede County Health Department (MO)',
    'Stone County Health Department (MO)',
    'Perry County Health Department (MO)',
    'Lincoln County Health Department (MO)',
    'Champaign-Urbana Public Health District',
    'McHenry County Department of Health (IL)',
    'Grundy County Health Department (MO)',
    # Allegheny County PA (2026-12-22): the county rates each violation High,
    # Medium or Low risk on its report PDF; each category counts once per
    # risk, 100 - 5H - 2M - L, and the placard caps (Consumer Alert 79,
    # Ordered to Close 65): never re-tiered or re-scored.
    'Allegheny County Health Department', 'Columbus Public Health', 'Erie County Department of Health (NY)',
    # YourFoodSafety Ohio counties (2026-12-22): the county marks each cited
    # section critical or not (priority / core), each section once,
    # 100 - 5P - C: never re-tiered or re-scored.
    'Mahoning County Public Health (OH)',
    'Greene County Public Health (OH)',
    'Sandusky County Health Department (OH)',
    'Mercer County Health District (OH)',
    'Ashland County Health Department (OH)',
    'Hocking County Health Department (OH)',
    # Iowa (2026-12-14): each report prints P / PF / C on each cited
    # provision: never re-tiered or re-scored.
    'Iowa Department of Inspections, Appeals, and Licensing',
    # Wyoming Department of Agriculture (2026-12-21): each report prints C /
    # NC on each cited item: never re-tiered or re-scored.
    'Wyoming Department of Agriculture',
    # Alaska DEC (2026-12-24): each cited item at its form item's usual
    # tier, set by the fetcher: never re-tiered or re-scored.
    'Alaska Department of Environmental Conservation',
    # Nebraska Agriculture (2026-12-28): the report's own tier on each
    # finding, checked against its totals table: never re-tiered or re-scored.
    'Nebraska Department of Agriculture',
    # Michigan Agriculture (2026-12-24): the department's Criticality on each
    # cited section: never re-tiered or re-scored.
    'Michigan Department of Agriculture and Rural Development',
    # Summit County UT (2026-12-21): the county's own 0-100 score and the
    # P / Pf / C field each cited Food Code section is filed under: never
    # re-tiered or re-scored.
    'Summit County Health Department (UT)',
    # Corpus Christi-Nueces County: each cited TX-form item carries the
    # district's 3 / 2 / 1 points (priority / priority foundation / core) and
    # its risk_score is the district's published 0-100 score (100 - those
    # points): never re-tiered or re-scored.
    'Corpus Christi-Nueces County Public Health District',
    # Abilene / Taylor County (Tyler EnerGov Civic Access): every cited item
    # comes with the agency's own group, "Priority Items (3 Points)" /
    # "Priority Foundation Items (2 Points)" / "Core Items (1 Point)", and
    # the official score is 100 minus those points: never re-tiered or
    # re-scored.
    'Abilene Environmental Health',
    # Napa County, CA: each OUT item carries the points the county assessed
    # (6 major / 2 minor risk factor, 1 good retail practice) and risk_score
    # is 100 - the county's printed total, which those points reproduce:
    # never re-tiered or re-scored.
    'Napa County Environmental Health',
    # Merced County, CA (2026-12-11): the county's own points per cited row
    # (7 major / 3 minor risk factor, 1 good retail practice, doubled on a
    # repeat) and risk_score is 100 - its printed total: never re-tiered or
    # re-scored.
    'Merced County Environmental Health',
    # Sonoma County, CA: every cited item's Status is the county's MAJ / MIN.
    'Sonoma County Environmental Health',
    # Mendocino County, CA: the Severity (Major / Minor) its reports print.
    'Mendocino County Environmental Health',
    # San Mateo County, CA (2026-12-11): the CalCode form item each citation
    # is filed under fixes the tier (1-23 priority foundation, the rest core),
    # scored by the fetcher with each item once.
    'San Mateo County Environmental Health',
    # Contra Costa County, CA (2026-12-11): the Major mark each citation
    # prints and its CalCode form item (1-22 risk factors, the rest good
    # retail practices) fix the tier, scored by the fetcher with each item
    # once.
    'Contra Costa Environmental Health',
    # Santa Cruz County, CA (2026-12-12): the MAJ / MIN marks of the form's
    # 24 critical items and the OUT marks of its good retail practices, each
    # item once, scored by the fetcher.
    'Santa Cruz County Environmental Health',
    # San Joaquin County, CA (2026-12-24): the Major / Minor line under each
    # cited item and the form item (1-23 risk factors) fix the tier, each
    # item once; Solano County, CA: every line is a major violation.
    'San Joaquin County Environmental Health Department',
    'Solano County Environmental Health',
    # Stanislaus County, CA: the department's Major mark and the state form's
    # item for the section each correction cites, scored by the fetcher.
    'Stanislaus County Department of Environmental Resources',
    # Columbia / Boone County, MO: the Food Code section cited fixes the tier.
    'Columbia/Boone County Public Health',
    # Pennsylvania: the Food Code provision cited (the state) or the FDA form
    # item cited (Philadelphia, Montgomery County) fixes the tier.
    'Pennsylvania Dept of Agriculture', 'Philadelphia Dept of Public Health',
    'Montgomery County Office of Public Health',
    'Madison County IN Health Department',
    # Marin County: the county's major flag; Salt Lake County: its '*' / '**'.
    'Marin County Environmental Health Services', 'Salt Lake County Health Department',
    # Cambridge MA: the designation printed with the provision; Berkeley CA:
    # the city's major / minor flags.
    'Cambridge Inspectional Services', 'City of Berkeley Environmental Health',
    # Boulder County: Colorado's library designation, section or form item.
    'Boulder County Public Health',
    'Anne Arundel County Department of Health',
    # Oklahoma, Mississippi: the state form item cited fixes the tier.
    'Oklahoma State Department of Health', 'Mississippi State Department of Health',
    # Michigan counties on Sword Solutions (2026-11-30): the county's own
    # P / F / C flag on every cited line; no score published.
    'Oakland County Health Division', 'Wayne County Public Health Division',
    'Washtenaw County Health Department', 'Livingston County Health Department',
    'Public Health Muskegon County', 'Allegan County Health Department',
    'Grand Traverse County Health Department', 'Marquette County Health Department',
    # Lake County, IL (2026-11-30): the county prints P / PF / C on every
    # cited provision of its report; no score published.
    'Lake County IL Health Department',
    # Kankakee County, IL (2026-12-06): the same vendor's report, the
    # county's P / PF / C on every cited provision; no score published.
    'Kankakee County IL Health Department',
    # Maine and Southwest District Health ID (2026-12-03): no score; the
    # state's critical mark / the severity each citation states.
    'Maine CDC Health Inspection Program', 'Southwest District Health (ID)',
    'Lincoln-Lancaster County Health Department', 'Kent County Health Department (MI)',
    # Houston's Hedgerow portal (2026-12-27): no score; the department's
    # Priority / Priority Foundation / Core on each citation.
    'Houston Health Department',
    'Barry-Eaton District Health Department (MI)', 'Calhoun County Public Health Department (MI)',
    'District Health Department #4 (MI)', 'Jackson County Health Department (MI)',
    'Branch-Hillsdale-St. Joseph Community Health Agency (MI)',
    # Florida FDACS (2026-12-22): no score; the P / Pf printed beside each
    # cited item of the report (else core), each item once.
    'Florida Department of Agriculture and Consumer Services',
    # Baltimore City MD (2026-12-06): no score; the report's critical items
    # (priority) and good retail items (core), each item once.
    'Baltimore City Health Department',
    # New York Agriculture and Markets (2026-12-28): no score; the form's
    # critical items 01-08 (priority) and general items 09-16 (core), each
    # item once, capped by the state's letter.
    'New York State Department of Agriculture and Markets',
    # Ventura County CA (2026-12-03): no score; each line's degree (4 major,
    # 3 minor).
    'Ventura County Environmental Health Division',
    # Springfield-Greene County MO (2026-12-03): no score; the department's
    # priority / nonpriority split of each observation.
    'Springfield-Greene County Health Department',
    # Vermont (2026-12-03): the state's own Rating Score; its critical mark
    # labels the line.
    'Vermont Department of Health',
    # San Bernardino County, CA (2026-12-03): the county's own 0-100 score;
    # no lines are published.
    'San Bernardino County Environmental Health Services',
    # Camden County, NJ (2026-11-30): no score; each cited New Jersey form
    # item takes the usual tier of its FDA form item (CAM_ITEM_FDA), capped
    # by the county's Evaluation.
    'Camden County NJ Department of Health',
    # Sussex County, NJ (2026-12-28): the same New Jersey form, read as
    # Camden's.
    'Sussex County NJ Department of Environmental and Public Health Services',
    # Burlington County, NJ (2026-12-28): the same form items from the
    # county's own report PDFs, graded as Camden's.
    'Burlington County NJ Health Department',
    # Gloucester County, NJ (2026-12-28): the same form items from the
    # county's Tyler portal reports, graded as Camden's.
    'Gloucester County NJ Department of Health',
    # 2026-12-07: the three statewide sources that publish each inspection's
    # cited lines beside the official score: North Carolina (the county's
    # (P) / (Pf) / (C) and demerits per item), Florida (High Priority /
    # Intermediate / Basic per line, matching the extract's counts) and South
    # Carolina (the tier the report prints per cited section, its Points).
    'North Carolina county health departments', 'Florida DBPR', 'SC DPH Food Grades',
    # Buncombe County NC (2026-12-24): the state's score from each report
    # PDF; a line's tier is the mark the inspector typed, else the Food
    # Code's, else the form item's, a label only.
    'Buncombe County Environmental Health',
    # Fairfax County VA (2026-12-10): the report's Priority / Priority
    # Foundation / Core heading over each citation.
    'Fairfax County Open Data',
})
# Sources whose tier was bounded by a per-item rule the stored row no longer
# carries (Chicago's item number, NYC's critical flag): a stored core line
# stays core and a stored non-core line never drops below priority_foundation.
BOUNDED_TIER_SOURCES = frozenset({
    'Chicago Open Data', 'NYC Open Data',
    # the department's Level per row: critical never below priority
    # foundation, general and administrative rows core
    'NYC Health Department (school cafeterias)',
})
MHD_SOURCE_SUFFIX = ' Health Dept'
_TIER_RANK = {'core': 0, 'priority_foundation': 1, 'core_': 0, 'priority': 2}
_MHD_DEMERIT = None


def _mhd_demerit_or_none_jurisdictions():
    """Display names of MyHealthDepartment jurisdictions whose portal publishes
    demerits or no score at all: their risk_score is computed from the
    scraped violations (from the pipeline's jurisdiction configs)."""
    global _MHD_DEMERIT
    if _MHD_DEMERIT is None:
        dp = _pipeline()
        names = set()
        for cfg in list(dp.DFW_JURISDICTIONS.values()) + list(dp.MHD_METRO_JURISDICTIONS.values()):
            if cfg.get('score_scale', '100') in ('demerit', 'none'):
                names.add(cfg['display_name'])
        _MHD_DEMERIT = frozenset(names)
    return _MHD_DEMERIT


_MHD_FORM_TIERS = None


def _mhd_form_tier_jurisdictions():
    """Display names of MyHealthDepartment jurisdictions whose lines take
    their tier from the form (a config 'tiers': Ohio's Standard Inspection
    Report items, the Colorado library, the Texas form). The entries listed
    by name above come first; this covers the ones added as a family (the
    39 Ohio health districts of 2026-11-30), so a new district can never be
    re-tiered from a category for want of a line here."""
    global _MHD_FORM_TIERS
    if _MHD_FORM_TIERS is None:
        dp = _pipeline()
        _MHD_FORM_TIERS = frozenset(
            cfg['display_name']
            for cfg in list(dp.DFW_JURISDICTIONS.values()) + list(dp.MHD_METRO_JURISDICTIONS.values())
            if cfg.get('tiers'))
    return _MHD_FORM_TIERS


def _healthspace_source(source):
    """The Wisconsin HealthSpace departments (one source label each, from
    the pipeline's HSP_CLIENTS), the Illinois departments and Delaware County
    PA on CDP's site (ILC_DEPTS, DCPA_SOURCE), the Ohio districts on the
    state's Accela site (OHA_AGENCIES) and Auglaize and Shelby counties OH, which file
    the same Ohio form (AGZ_SOURCES): no score published, risk computed
    from the tier each line carries (the department's own, the Food Code
    section's or the form item's), so never re-tiered."""
    dp = _pipeline()
    return (source in dp.HSP_SOURCES or source in dp.ILC_SOURCES or source == dp.DCPA_SOURCE
            or source in dp.OHA_SOURCES or source in dp.AGZ_SOURCES)


def score_policy(source, original_score=None):
    """'computed' (points move with the tiers), 'source_tiers' (computed, but
    from tiers the source stated) or 'official'."""
    source = source or ''
    if source in SCORE_FROM_TIERS_SOURCES:
        return 'computed'
    if source in SOURCE_TIER_SCORE_SOURCES or _healthspace_source(source):
        return 'source_tiers'
    if source in SOURCE_TIER_SOURCES:
        return 'official'
    if source.endswith(MHD_SOURCE_SUFFIX):
        juris = source[:-len(MHD_SOURCE_SUFFIX)]
        if juris in _mhd_demerit_or_none_jurisdictions() or original_score is None:
            # computed either way; from the form's tiers where the config
            # reads them, and then a category must not move the points
            return 'source_tiers' if juris in _mhd_form_tier_jurisdictions() else 'computed'
        return 'official'
    return 'official'


def tier_policy(source):
    """'fixed' (source-stated, never re-tiered), 'bounded' (Chicago, NYC) or 'free'."""
    source = source or ''
    if source in SOURCE_TIER_SOURCES or _healthspace_source(source):
        return 'fixed'
    if source in BOUNDED_TIER_SOURCES:
        return 'bounded'
    if (source.endswith(MHD_SOURCE_SUFFIX)
            and source[:-len(MHD_SOURCE_SUFFIX)] in _mhd_form_tier_jurisdictions()):
        return 'fixed'
    return 'free'


def bounded_tier(stored_sev, new_sev):
    """The conservative bound for Chicago/NYC lines (see BOUNDED_TIER_SOURCES)."""
    if stored_sev == 'core':
        return 'core'
    if _TIER_RANK.get(new_sev, 0) < _TIER_RANK['priority_foundation']:
        return 'priority_foundation'
    return new_sev


def _line_parts(v):
    """(category, severity, text) from a violation entry (list/tuple or dict)."""
    if isinstance(v, dict):
        return (v.get('category', 'unclassified'), v.get('severity', 'core'),
                str(v.get('description', '') or ''))
    if isinstance(v, (list, tuple)) and len(v) >= 3:
        return (str(v[0]), str(v[1]), str(v[2]))
    return None


# An inspector's note (dinescores_pipeline.note_lines) counts as a finding
# only when Jev's summary, decided with confidence, names the problem it
# records, and no cited line of the same inspection names that problem
# already (a note that restates a citation is not a second finding). The
# summary question asks what is TRUE of what the inspector observed, so
# "Coolers <45F: OK" and "all temperatures in range" answer none_of_these.
# The problem's level gives the tier: an active hazard is priority (5
# points), a risk factor priority foundation (2), the rest core (1).
NOTE_TIER_BY_LEVEL = {'CRITICAL': 'priority', 'WARNING': 'priority_foundation', 'INFO': 'core'}


def note_problem(d):
    """The phrase a note line's reading names as a problem, else None."""
    if d is None or d['used'].get('summary') not in ('jev', 'phrase_guard'):
        return None
    phrase = d['summary']
    return phrase if phrase in SUMMARY_LEVEL_BY_PHRASE else None


# A note counts only for a problem no cited line names, and a cited line
# names its problem three ways. (1) By its phrase: Jev's, else the regex's.
# Jev answers "none of these" for many of a department's stock sentences
# (Austin's "Observed establishment operating without a valid permit"), so a
# note saying "the food permit was expired" under that citation took a point
# of its own: 5 of the 7 notes counted in Austin's first load of comments
# (2026-12-26) were that one. (2) By its words, for the problems whose
# phrases come in variants: a note about roaches, rodents or flies is the
# detail of a cited pest item whatever phrase either line got (the pest and
# sewage text rules still read the note, so a live roach in a note is an F
# all the same); likewise a permit, a food manager's certificate, a hand
# sink, hot water. (3) By pointing at the notes: "See inspector notes on second page"
# under a cited item makes the notes that item's own detail, and none
# counts. Erring this way a real second problem of a cited kind goes
# uncounted, never a cited one counted twice.
NOTE_PEST_PHRASES = frozenset({'Live roaches found', 'Rodent activity detected', 'Flies/Gnats present',
                               'Pests found'})
NOTE_CITED_TOPICS = (
    (NOTE_PEST_PHRASES, re.compile(
        r'\b(?:pests?|vermin|rodents?|mice|mouse|rats?|(?:cock)?roach(?:es)?|insects?|fl(?:y|ies)|gnats?|'
        r'droppings?)\b', re.I)),
    (frozenset({'Permit not posted'}), re.compile(r'\b(?:permits?|licen[cs]es?)\b', re.I)),
    (frozenset({'No certified food manager', 'No food handler cards'}), re.compile(
        r'\bfood (?:protection |safety )?managers?\b|\bCFP?M\b|\bmanager(?:\'s)? certif|\bfood handlers?\b',
        re.I)),
    (frozenset({'Hand sink blocked/dirty'}), re.compile(
        r'\bhand\s*-?\s*(?:wash(?:ing)?|sinks?)\b|\bhandsinks?\b|\blavator(?:y|ies)\b', re.I)),
    # Hot water: the note must speak of it too (the third pattern), since its
    # phrase is the sink's ("3 compartment sink needs to reach 110 degrees F"
    # read 'Dishwasher not sanitizing' under a cited 5-103.11, Austin
    # 2025-10-01); a dish machine at 0 ppm under that citation still counts.
    (frozenset({'Dishwasher not sanitizing', 'Hand sink blocked/dirty'}), re.compile(r'\bhot water\b', re.I),
     re.compile(r'\bhot water\b|\bwater temp|\bsinks?\b[^.;]{0,80}\b(?:reach\w*|degrees?)\b|\bsinks?\b[^.;]{0,80}\u00b0',
                re.I)),
)
# A permit's status is paperwork, not food safety. The departments that print
# it as an item of its own ship it as a note that never counts (Suffolk
# County, Erie County NY, FDACS), so a note whose one problem is the permit
# (expired, missing, not posted) never counts either. Austin's first loads
# (2026-12-26): 102 of the 151 notes counted said only that the food permit
# had expired, most of them written during the months the department had
# paused renewals and inspectors were not citing item 1a for it. The note
# still ships and shows.
NOTE_NEVER_COUNT_PHRASES = frozenset({'Permit not posted'})
NOTE_CITED_REFERS_RE = re.compile(
    r"\bsee\b[^.;]{0,40}\b(?:inspector(?:'s|s)?\s+|additional\s+|general\s+)?(?:notes?|comments?)\b", re.I)


def _cited_problems(parts, readings, dp):
    """(phrases, findings, refers): the phrases the cited lines and counted
    notes carry (Jev's and the regex's), the cited lines' own finding text,
    and whether a cited line points at the notes."""
    phrases, findings, refers = set(), [], False
    for d, p in zip(readings, parts):
        note = dp.is_note_line(p)
        if note and p[1] not in dp.NOTE_COUNTED_TIERS:
            continue
        phrases.add(d['summary'])
        if note:
            continue
        found = dp.finding_text(p[2])
        findings.append(found)
        phrases.add(dp._paraphrase_violation(p[2]))
        refers = refers or bool(NOTE_CITED_REFERS_RE.search(p[2] or ''))
    return phrases, findings, refers


def _topic_cited(phrase, findings, note=''):
    """True when `phrase` belongs to a topic one of the cited findings names
    (and, for a topic with a pattern of its own, the note speaks of it)."""
    for family, rx, *own in NOTE_CITED_TOPICS:
        if phrase in family and (not own or own[0].search(note or '')) \
                and any(rx.search(t) for t in findings):
            return True
    return False


def count_problem_notes(rec, parts, readings, dp):
    """Count the notes that record a problem no citation names: re-tier each
    'note-<tier>' and take its points off rec['risk_score'] (whatever scale
    the source's score is on). Returns how many were counted. A note
    already counted (a record read twice in one run) is not counted again."""
    cited, findings, refers = _cited_problems(parts, readings, dp)
    if refers:
        return 0                         # the notes are a cited item's own detail
    taken = {}
    for i, (d, p) in enumerate(zip(readings, parts)):
        if not dp.is_note_line(p) or p[1] != dp.NOTE_TIER or not dp.note_may_count(p[2]):
            continue                     # a cited item's caption, a counted note, a fix since an
            #                              earlier visit, a pointer to a cited item, advice alone
        phrase = note_problem(d)
        if not phrase or phrase in NOTE_NEVER_COUNT_PHRASES or phrase in cited or phrase in taken.values() \
                or _topic_cited(phrase, findings, p[2]):
            continue
        taken[i] = phrase
    vio = list(rec.get('violations') or [])
    if not taken or len(vio) != len(parts):
        return 0                         # a line that did not parse: positions unknown
    points = {'priority': 5, 'priority_foundation': 2, 'core': 1}
    lost = 0
    for i, phrase in taken.items():
        tier = NOTE_TIER_BY_LEVEL.get(SUMMARY_LEVEL_BY_PHRASE[phrase][0], 'core')
        c0, _, t = parts[i]
        vio[i] = [c0, 'note-' + tier, t]
        lost += points[tier]
    rec['violations'] = vio
    if isinstance(rec.get('risk_score'), (int, float)):
        rec['risk_score'] = max(0, rec['risk_score'] - lost)
    rec['note_points'] = lost
    return len(taken)


def apply_to_inspections(inspections, reader, use=None, label='run'):
    """Phase 2: read every violation line of the fetched inspection records
    with Jev and apply the decisions in `use` (default: the reader's decide
    set in decide mode, nothing in shadow mode). Mutates records in place:

      violations[i]        -> [category, severity, text] (category/tier only
                              when 'category' is decided; a source-stated tier
                              never moves; Chicago/NYC stay within their bound)
      risk_score           -> recomputed only where the source computes it
                              from tiers AND the stored score still matches
                              the stored tiers
      pv/pfv/cv/tv counts  -> from the final tiers
      _jev                 -> {'forces_f': bool|None, 'chips': list|None,
                              'summaries': list|None} for the output paths;
                              None means "Jev did not decide, use today's
                              functions"

    Fail open at every level: a line without a judgment gets today's regex,
    a record that raises is left untouched and counted. Returns a stats dict
    for the run summary. Never raises for reader or network reasons."""
    dp = _pipeline()
    t0 = time.time()
    if use is None:
        use = set(reader.decide_set) if reader.mode == 'decide' else set()
    use = set(use) & set(QUESTIONS)
    stats = {
        'mode': reader.mode, 'decide': sorted(use), 'model': reader.client.model,
        'question_set': QUESTION_SET_VERSION, 'records': len(inspections),
        'records_with_violations': 0, 'lines': 0, 'distinct_texts': 0, 'lines_with_judgment': 0,
        'decisions': {q: {'jev': 0, 'regex': 0} for q in QUESTIONS},
        'f_vs_regex': {'agree': 0, 'regex_only': 0, 'jev_only': 0},
        'rescored_records': 0, 'retiered_lines': 0, 'record_errors': 0,
    }
    texts = []
    for rec in inspections:
        try:
            for v in rec.get('violations') or []:
                parts = _line_parts(v)
                if parts and parts[2].strip():
                    texts.append(parts[2])
        except Exception as e:                   # a record we cannot read is left to the regex
            stats['record_errors'] += 1
            log.warning(f'Jev pass: unreadable violations on a record ({type(e).__name__})')
    stats['lines'] = len(texts)
    stats['distinct_texts'] = len({normalize_text(t) for t in texts})
    judgments = reader.judge_texts(texts, label=label) if texts else {}
    stats['lines_with_judgment'] = sum(1 for t in texts if judgments.get(normalize_text(t)))

    for rec in inspections:
        vio = rec.get('violations') or []
        if not vio or not isinstance(vio, (list, tuple)):
            continue
        stats['records_with_violations'] += 1
        try:
            _apply_to_record(rec, vio, judgments, use, stats, dp)
        except Exception as e:                   # one bad record never stops the run
            stats['record_errors'] += 1
            log.warning(f'Jev pass: record left as read by the regex ({type(e).__name__})')
    stats['reader'] = {k: v for k, v in reader.stats.items() if k != 'cache_files_written'}
    stats['summary_lines'] = reader.summary_lines() + [
        f"  decisions: " + ', '.join(f"{q} {stats['decisions'][q]['jev']} jev / {stats['decisions'][q]['regex']} regex"
                                     for q in QUESTIONS),
        f"  F vs regex on judged records: {stats['f_vs_regex']['agree']} agree, "
        f"{stats['f_vs_regex']['regex_only']} regex-only F, {stats['f_vs_regex']['jev_only']} jev-only F",
        f"  re-tiered lines: {stats['retiered_lines']}, re-scored records: {stats['rescored_records']}, "
        f"record errors: {stats['record_errors']}",
    ]
    stats['elapsed_s'] = round(time.time() - t0, 1)
    return stats


def _apply_to_record(rec, vio, judgments, use, stats, dp):
    source = rec.get('source') or ''
    tp = tier_policy(source)
    sp = score_policy(source, rec.get('original_score'))
    parts = [_line_parts(v) for v in vio]
    parts = [p for p in parts if p]
    if not parts:
        return
    line_texts = [p[2] for p in parts]
    joined = '|||'.join(t for t in line_texts if t)
    readings = []
    shadow_f = False
    any_judged = False
    for (c0, s0, t) in parts:
        j = judgments.get(normalize_text(t))
        if j:
            any_judged = True
        d = decide(t, j, source_severity=(s0 if tp == 'fixed' else None), use=use)
        if d['used'].get('hazard') == 'cited_item':
            # The code reads a cited pest item itself, with or without an
            # answer. Left to the regex when no line of the record had one
            # (a new wording in a run Jev did not answer), Montgomery
            # County's item would have been an F.
            any_judged = True
        if d.get('forces_f') and dp.is_note_line((c0, s0, t)) and dp.note_is_fixed(t):
            # a note whose pest or sewage words sit only in sentences that
            # report an earlier problem fixed cannot make an F
            h = dp.note_hazard_text(t)
            if not (STRONG_HAZARD_WORD_RE.search(h) or NAMED_VERMIN_RE.search(h)):
                d = dict(d, forces_f=False)
        readings.append(d)
        for q in QUESTIONS:
            if q in use:
                stats['decisions'][q]['jev' if d['used'][q] == 'jev' else 'regex'] += 1
        # what the hazard question would decide, whatever this run's mode
        shadow_f = shadow_f or decide(t, j, None, None, {'hazard'})['forces_f']
    if any_judged:
        regex_f = dp.has_active_pest_or_sewage(joined)
        if regex_f and shadow_f:
            stats['f_vs_regex']['agree'] += 1
        elif regex_f:
            stats['f_vs_regex']['regex_only'] += 1
        elif shadow_f:
            stats['f_vs_regex']['jev_only'] += 1
        else:
            stats['f_vs_regex']['agree'] += 1

    result = {'forces_f': None, 'chips': None, 'summaries': None}

    if 'category' in use:
        old_tiers = [s0 for (_, s0, _) in parts]
        new_lines = []
        for d, (c0, s0, t) in zip(readings, parts):
            if dp.is_note_line((c0, s0, t)):
                new_lines.append([c0, s0, t])       # a note keeps its tier: it is not a citation
                continue
            sev = d['severity']
            if tp == 'bounded':
                sev = bounded_tier(s0, sev)
            if sev != s0:
                stats['retiered_lines'] += 1
            new_lines.append([d['category'], sev, t])
        if sp == 'computed':
            old_score, _, _, _ = dp.calc_risk_score([(c0, s0, t) for (c0, s0, t) in parts])
            if old_score == rec.get('risk_score'):
                new_score, _, _, _ = dp.calc_risk_score([tuple(x) for x in new_lines])
                if new_score != rec.get('risk_score'):
                    stats['rescored_records'] += 1
                rec['risk_score'] = new_score
        rec['violations'] = new_lines
        _, pv, pfv, cv = dp.calc_risk_score([tuple(x) for x in new_lines])
        rec['priority_violations'] = pv
        rec['priority_foundation_violations'] = pfv
        rec['core_violations'] = cv
        rec['total_violations'] = sum(1 for x in new_lines if not dp.is_note_line(x))

    if any_judged:
        if 'hazard' in use:
            result['forces_f'] = any(d['forces_f'] for d in readings)
            if result['forces_f']:
                # Every finding a minor one (dead or trapped pests, ants):
                # the grade is capped at C instead of forced to F. The split
                # is the pipeline's code, not a Jev answer.
                result['pest_minor'] = dp.text_cap_of_lines(
                    [(t, d['forces_f']) for d, (_, _, t) in zip(readings, parts)]) == dp.TEXT_CAP_GRADE
        if 'summary' in use:
            counted = count_problem_notes(rec, parts, readings, dp)
            if counted:
                stats['counted_notes'] = stats.get('counted_notes', 0) + counted
        if use:
            # the keyword rules never read a note; a note counted as a
            # finding is read like any other
            now = [_line_parts(v) for v in rec.get('violations') or []]
            if len(now) != len(parts) or not all(now):
                now = parts
            read = [p[2] for p, q in zip(parts, now)
                    if not dp.is_note_line(p) or q[1] in dp.NOTE_COUNTED_TIERS]
            result['chips'] = detect_infractions(read, judgments, use=use)
            summaries = summarize_violations(read, judgments, use=use)
            for s in summaries:
                s['verbatim'] = s['verbatim'][:200]
            result['summaries'] = summaries
    rec['_jev'] = result


# ─── CLI (debugging aid; prints no secrets) ──────────────────────────────────

def main(argv=None):
    import argparse
    p = argparse.ArgumentParser(description='DineScores Jev reader')
    p.add_argument('--check', action='store_true', help='GET /v1/models with the configured key (spends no tokens)')
    p.add_argument('--line', nargs='*', help='judge these violation lines (uses and extends the cache)')
    p.add_argument('--cache-dir', default=CACHE_DIR)
    p.add_argument('--mode', default=None, help='override JEV_MODE for this call')
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    client = JevClient()
    print(f'key configured: {client.configured}; model: {client.model}; '
          f'question set: {QUESTION_SET_VERSION} ({question_set_fingerprint()[:12]}); '
          f'mode: {args.mode or jev_mode()}')
    if args.check:
        models = client.list_models()
        for m in models.get('models', []):
            print(f"  {m.get('name')}: {m.get('description')}")
    if args.line:
        reader = JevReader(mode=args.mode or jev_mode() or 'shadow', client=client,
                           cache=JudgmentCache(args.cache_dir))
        if reader.mode == 'off':
            reader.mode = 'shadow'
        judgments = reader.judge_texts(args.line, label='cli')
        for t in args.line:
            d = decide(t, judgments.get(normalize_text(t)))
            print(json.dumps({k: d[k] for k in ('text', 'category', 'severity', 'tier_from', 'forces_f',
                                                 'hazard', 'summary', 'chips', 'used', 'jev')},
                             ensure_ascii=False, indent=1))
        reader.flush_cache('cli')
        for line in reader.summary_lines():
            print(line)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
