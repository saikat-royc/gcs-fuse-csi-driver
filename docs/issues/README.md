<!--
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Acceptance Criteria Authoring Guide & Rubric

Reusable standard for creating `docs/issues/<issue-slug>/acceptance-criteria.md` files in this repository. Each file locks an observable, human-reviewed contract in a **standalone spec-first PR before implementation code is written**.

## When to Create One

- Before implementing a non-trivial bug fix, flag/config change, admission check, or fuzzing/hardening task.
- When changing behavior that spans modes (for example, sidecar mode vs. shared-mount mode) or crosses package boundaries.
- Skip for typo fixes, comment-only cleanups, or single-line mechanical edits.

## Required File Layout

1. **Apache-2.0 Markdown license header** (exact 15-line block from `hack/boilerplate/boilerplate.md.txt`, replacing `YEAR` with the current year).
2. **Title:** `# <Feature or bug title>: acceptance criteria`
3. **One-line `Status:` summary:** States whether all criteria are `open` (spec-first PR) or lists which PRs met them.
4. **`## Scope`:** Lists the target functions/components in scope, explicit non-goals, and relevant test/dependency constraints (for example, stdlib-only fuzzing with zero new `vendor/` deps).
5. **Status legend:**
   - `open`: planned, no merged PR meets it yet.
   - `met`: merged with passing linked test(s) or build check(s).
   - `deferred`: explicitly moved out of scope with rationale.
6. **`## Criteria` 4-column table:** `| ID | Criterion | Status | Tests |`

## Schema Precedence

This guide is authoritative for `docs/issues/*/acceptance-criteria.md` files. It intentionally waives generic multi-section feature-spec sections (e.g., `Problem Statement`, `Alternatives Considered`, `Risks & Limits`, `Detailed Implementation Plan`) to keep contracts simple, concise, and directly falsifiable.

For large multi-PR architectural changes that genuinely require trade-off analysis, author a separate design doc and link it from `## Scope`.

## Quality Rubric (Check Before Merging a Spec PR)

- **Observable and falsifiable:** Describe exact inputs, outputs, error conditions, and side effects that a test can fail on. Avoid vague wording such as "works properly" or "handles edge cases safely".
- **Weakest valid invariant (no implementation or fixture overfitting):** State the least restrictive behavioral contract that solves the problem. Do not lock internal data structures, mutex types, helper names, or hardcoded mock/test fixtures into criteria when multiple clean implementations satisfy the caller contract.
- **Fail loudly (no silent fallbacks):** When invalid input or missing state must be rejected, specify the explicit error or unchanged-state behavior rather than silent empty-string defaults or swallowed errors.
- **Cover every affected mode:** When behavior differs between modes (for example, sidecar vs. shared-mount, enabled vs. disabled flags, valid vs. invalid values), state the contract for each mode explicitly.
- **Map every ID to an oracle:** Name the planned unit test, property/fuzz test, E2E test, or `Makefile` target in the `Tests` column.
- **No implementation code in the spec PR:** Keep the spec-first PR strictly Markdown. Do not bundle `.go`, `Makefile`, or `vendor/` edits into it.
- **Honest status lifecycle:** Every new criterion starts as `open`. Flip a row from `open` to `met` only in the PR that lands its passing test or check, updating the `Tests` column to match final function names.
- **Strict OSS hygiene:** Zero internal links, internal issue/review IDs, corp emails, or unpatched vulnerability details. Write positive invariants and neutral hardening goals only. Pass `hack/verify-boilerplate.sh` and `hack/verify-oss-hygiene.py`.

## Copy-Paste Template

```markdown
<!-- Copy the 15-line Apache-2.0 header from hack/boilerplate/boilerplate.md.txt (current year). -->

# <Feature or issue title>: acceptance criteria

Status: all criteria open (spec-first contract prior to implementation PR).

## Scope

Covers <target package/functions>. Out of scope: <non-goals>.
Constraints: <e.g., zero new vendor/ deps, stdlib testing.F only>.

Status values: **open** (planned, no passing test on main), **met** (verified by named passing test/target), **deferred** (explicitly moved out of scope).

## Criteria

| ID | Criterion | Status | Tests |
| :--- | :--- | :---: | :--- |
| ID-1 | <Observable invariant covering valid and invalid inputs across all affected modes.> | open | `<TestName>` |
| ID-2 | <Error, safety, or build-target invariant.> | open | `<FuzzOrTargetName>` |
```

## Workflow Summary

1. Open a standalone PR adding only `docs/issues/<issue-slug>/acceptance-criteria.md` (all rows `open`).
2. Review criteria with humans (and optionally a fresh zero-context AI reviewer) until unambiguous and falsifiable.
3. Merge the spec PR first, then implement the fix and tests in a follow-up PR that cites each criterion ID and flips `open` -> `met`.
