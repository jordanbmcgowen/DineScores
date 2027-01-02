# People's names never ship

Read before adding a source with inspector comments, or writing any test,
fixture or file from real reports.

- **People's names never ship** (not on the site, not in D1, not in the
  Jev cache or any seed, artifact or file of this public repository). Many
  readers left them out themselves (San Mateo, Medina, Hendricks, Wyoming;
  the bullets below), but inspectors write them into findings and notes
  everywhere: the person in charge ("PIC Maria stated"), a certificate's
  holder, the inspector ("EHS Jane Doe"), food handlers in a list, an
  inspector's e-mail. On 2026-12-27 about 5,900 distinct lines of the
  newest visits named someone, in 153 sources (Florida DBPR 2,900;
  Allegheny, Erie County OH, Fairfax, Vermont among them). Since then
  `unname_people` (dinescores_pipeline.py, PEOPLE'S NAMES) takes the
  person out and keeps every other word, as the 2026-12-09 rule wants:
  'PIC Maria stated' -> 'PIC stated', 'spoke with Maria' -> 'spoke with
  staff', 'employees: Ana G, Rosa H' -> 'employees: [name], [name]', a
  personal address -> '[email]'. A capitalised word is a name only beside a
  clue (a role before it, a verb of speech after it, an honorific, a label,
  "spoke with") or as a first-and-last pair from the Census lists
  (`data/person_names.txt`); firms, brands, places, streets and equipment
  stay (`PN_ORG_AFTER_RE`, `PN_ORG_WORDS`, `PN_BRAND_PAIRS`, the towns of
  `city_sizes.json`). `main()` runs `unname_records` on every record before
  Jev reads it; `write_d1_sql` and `write_data_js` clean summaries kept
  from earlier runs. **No grade moves**: the text rules that cap a grade
  (`regex_text_cap`, the pest and sewage reading) gave the same answer on
  all 5,900 lines before and after, and nothing changes a score or a
  result. Jev keeps its answers: `jev_reader.TEXT_ALIASES` maps a cleaned
  line to the text it was cached under, and the answer is stored again
  under the clean text (`lines_unnamed_alias`); a line's own earlier answer
  wins over one cached under its clean text, and
  `scripts/unname_jev_cache.py` copied the cache's answers under the
  cleaned lines (`jev_20261227T132016Z_unname.jsonl.gz`, 18,764 lines).
  Stored rows were cleaned by `data/d1_seed_2026-12-27_unname.sql.gz`
  (18,609 inspections, 20,045 lines, and 1,848 places' summaries) from
  `scripts/unname_d1.py` (export-d1.yml `unname`: read-only, about 50
  minutes over 3.4M inspections, writes UPDATEs holding the new text alone,
  each guarded by the stored text's length, so a row a refresh rewrote in
  between is left alone). A second pass the same evening
  (`d1_seed_2026-12-27_unname_2.sql.gz`, 69 rows) caught rows written in
  between and the rest of long name lists: since then a comma list that
  lost its last entry loses the rest too (`_pn_list_tail`: 'for Ana, Rosa,
  staff hired' -> 'for staff hired'; a lone unknown word stays, 'in
  Pavilion, staff'). A new reader needs nothing of its own, but a field that
  is only a name (an inspector, a "received by") is still left out at the
  reader. The Jev cache files and seeds committed before 2026-12-27 still
  hold the old text in git history. **Some sources need the strict net**
  (2026-12-28): inspectors who write staff by a first name the Census lists
  lack ("cleaned by <name>", "<name> and <name> assisted the inspection",
  "PIC <name> moved the milk") get past the clue rules. Pasadena and
  Nebraska call `mark_unknown_names` in their readers; Fort Wayne / Allen
  County IN, Boone County IN, Sussex County NJ, Auglaize and Shelby OH and
  the YourFoodSafety Ohio counties are in `STRICT_NAME_SOURCES`, which
  `unname_records` runs after the scrub (`strict_unname`): every
  capitalised word neither data/plain_words.txt nor `STRICT_NAME_PLAIN`
  holds becomes '[name]', the place's own name and town stay, a town or
  street that is a first name too stays beside 'County' or 'Blvd'
  (`STRICT_NAME_PLACES`), 'Sloppy Joe', 'Bain Marie' and "Don't" stay whole
  (`STRICT_NAME_KEEP_RE`) and an inspector's initials signing a remark go.
  It cannot go sitewide (14.6% of 133k lines would change). Read a new
  comment-heavy source's first lines for names before calling its load
  done; if one ships, add the source there and its brands and
  abbreviations to the list, never a first name. Tests: `python3 -m unittest
  tests.test_unname_people` (made-up names only; never put a real
  person's name in a test, fixture, commit or PR).
