# Public reopening follow-ups without a score

An affirmative, unconditional reopening decision in an official follow-up is
a public regulatory event, not a new numerical grade. The shared
MyHealthDepartment importer retains these when the source's 0–100 scale
publishes a placeholder zero and cites no violations. It reads an explicit
decision from the detail page, not a matching word in the violation text.
Raw comments are not persisted because some jurisdictions include personal
details. Blank, negative, conditional, and unreadable records do not become
reopening clearances. Other score scales retain their existing zero semantics.

The shared D1 store, map detail, public restaurant page and public restaurant
API keep the follow-up separate from score history. Each follow-up has an
official report URL and a stable DineScores link. A clearance older than the last
scored visit remains in history but does not display as the current banner.
Non-MyHealthDepartment source adapters are unchanged unless they explicitly
produce supported, verified data; this is not a mass regrade or an assumption
that all jurisdictions issue reopenings in the same form.

The seed uses the existing D1 loader and adds only the Nov. 16, 2026
[Orange County, TX follow-up](https://inspections.myhealthdepartment.com/orangecotx/inspection/?inspectionID=8C182CE3-DA66-47BE-87B9-1EC6CC4D254A).
It does not change the restaurant row, its Nov. 10 score of 61, or any other
inspection. A subsequent refresh produces the same stable ID if the source
returns the follow-up. Earlier records outside refresh windows have not been
backfilled system-wide.
