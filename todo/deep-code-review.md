# Delete refactor branch and start deep code review

Context: user asked to delete the merged `safety-refactor` branch and then,
from `main` at `c217cbb`, start a deep code review. No push is requested and
`origin/main` must remain untouched. Review findings should be reported, not
silently fixed, unless the user asks for changes.

- [-] Confirm `safety-refactor` is merged into `main`, then delete the local branch.
- [ ] Load the go-code-review skill and establish review scope from `main`.
- [ ] Perform a deep, evidence-based review of the merged refactor and report prioritized findings.
- [ ] Remove this meta plan after the review is handed off.
