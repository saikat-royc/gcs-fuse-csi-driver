---
name: maintain-docs
description: Keep repository documentation, package READMEs, and architecture maps synchronized with source code and verification checks.
---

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

# Maintain Repository Docs (`maintain-docs`)

Canonical doc map and maintenance rules for `gcs-fuse-csi-driver`. Update the matching doc in the same PR whenever behavior, flags, invariants, package boundaries, or verification commands change.

## Canonical Document Map

| Document | Role | Authoritative Sources to Check |
| :--- | :--- | :--- |
| `AGENTS.md` | Agent rules, doc map, build/verify commands, audit stamp, `(not enforced)` tags, Package Verification Matrix | `Makefile`, `hack/verify-all.sh`, `.github/workflows/ci.yml`, `.prow/presubmit.yaml` |
| `EGM.md` | Terse top-level system blueprint and global invariants | `cmd/*/main.go`, `pkg/README.md`, `proto/mounter/mounter.proto` |
| `docs/dev/code-layout.md` | Directory map, package-layering diagram, and blocked import rules | `go list -mod=vendor -json ./pkg/... ./cmd/...`, `hack/verify-layers.py` |
| `docs/issues/README.md` | Generic acceptance-criteria rubric, quality bar, status lifecycle, and template for spec-first PRs | `docs/issues/*/acceptance-criteria.md`, `hack/verify-oss-hygiene.py` |
| `docs/architecture.md` | End-to-end Mount, FD-handoff, webhook, and `deploy/` flows | `pkg/csi_driver/`, `pkg/csi_mounter/`, `pkg/sidecar_mounter/`, `pkg/webhook/` |
| `docs/development.md` | Existing developer setup and workflow guide | `Makefile`, `hack/` |
| `docs/known-issues.md` | Existing user- and developer-visible known issues | Issue tracker and active code guards |
| `docs/troubleshooting.md` | Existing debugging and triage guide | Runtime error paths and logs |
| `test/README.md` | Existing unit, sanity, and E2E test instructions (`make unit-test`, `make sanity-test`) | `Makefile`, `test/` |
| `cmd/README.md` | Binary entry points contract | `cmd/*/main.go` |
| `proto/README.md` | Shared-node gRPC/protobuf contract | `proto/mounter/mounter.proto` |
| `pkg/**/README.md` | Package-level contracts and invariants (skip `vendor/` and `test/vendor/`) | Co-located `*.go` and `*_test.go` files |

## Maintenance Rules

1. **Co-located updates:** If a PR changes `pkg/<dir>/*.go`, check and update `pkg/<dir>/README.md` in the same PR (`hack/verify-readme-sync.sh` emits an advisory reminder).
2. **No duplicate homes:** Update existing docs (`docs/development.md`, `docs/known-issues.md`, `docs/troubleshooting.md`, `test/README.md`) instead of creating parallel copies.
3. **No unverified claims:** Tag non-security rules that lack an automated test or `hack/verify-*.py` check as `(not enforced)` in `AGENTS.md`; graduate the tag only in the PR that adds the enforcing test or check.
4. **License header & hygiene:** Keep the Apache-2.0 header from `hack/boilerplate/boilerplate.md.txt` immediately below optional YAML frontmatter (`hack/verify-boilerplate.sh`), and pass `hack/verify-oss-hygiene.py`.
5. **Adding future docs:** When adding a new best-practice guide, glossary, issue rubric, or runbook under `docs/`, register one row in the table above and link it from `AGENTS.md` and `EGM.md` in the same PR.
