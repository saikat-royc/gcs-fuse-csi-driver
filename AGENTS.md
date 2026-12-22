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

# Repository Agent Guidelines (`AGENTS.md`)

<!-- Last full audit: 2026-12-22 (commit e23c9088) -->

## Documentation & EGM Convention
- **Root-only `EGM.md` / subdir `README.md`:** Keep root `README.md` untouched (human landing page). The top-level EGM blueprint lives at [EGM.md](./EGM.md); subdirectories use `README.md` (see [pkg/README.md](./pkg/README.md), [cmd/README.md](./cmd/README.md), [proto/README.md](./proto/README.md)).
- **Top-level doc map (extensible):** Register new guides and rubrics in [.agents/skills/maintain-docs/SKILL.md](./.agents/skills/maintain-docs/SKILL.md). Active references: [docs/dev/code-layout.md](./docs/dev/code-layout.md) (layering diagram linked to [hack/verify-layers.py](./hack/verify-layers.py)), [docs/issues/README.md](./docs/issues/README.md) (generic acceptance-criteria rubric & template), [docs/architecture.md](./docs/architecture.md), [docs/development.md](./docs/development.md), [docs/known-issues.md](./docs/known-issues.md), [docs/troubleshooting.md](./docs/troubleshooting.md), and [test/README.md](./test/README.md).
- **Acceptance criteria schema (contract-first, simplicity over prose):** [docs/issues/README.md](./docs/issues/README.md) is authoritative for `docs/issues/<issue-slug>/acceptance-criteria.md`. We intentionally waive generic multi-section feature-spec templates (e.g., `Problem Statement`, `Alternatives Considered`, `Risks & Limits`, `Detailed Implementation Plan`) in favor of a simple, falsifiable 2-section contract (`## Scope` + `## Criteria`). Human and AI reviewers (including zero-context spec reviews) should grade scope clarity, edge cases, affected-mode coverage, test-oracle falsifiability, and OSS hygiene rather than missing prose sections. Put multi-PR architectural trade-offs in a separate design doc.
- **Do not run `/egm-bootstrap` at repo root `.`** with default `README.md` (`target_filename` applies globally per invocation). Run per package under `pkg/` or `cmd/` (note `/egm-bootstrap` treats each run root as Hay and writes a `README.md` in every retained child dir), then reformat package roots to Peanut templates, fold small `cmd/` dirs inline, and update root `EGM.md` directly. Every directory under `pkg/` has its own `README.md`; the 4 intentionally folded dirs with no `README.md` are `cmd/{csi_driver,metadata_prefetch,sidecar_mounter,webhook}`.
- **`/egm-drift-report` targeting:** Point `/egm-drift-report` at the exact retained contract files (`EGM.md` plus kept subdirectory `README.md` files), excluding the 4 intentionally folded `cmd/` dirs, root `README.md`, `vendor/`, and `test/vendor/`.
- **Skip vendored trees:** Never run bootstrap, drift scans, or manual edits inside `vendor/` or `test/vendor/` (when editing Go or proto files under `pkg/` or `proto/`, sync the tracked `test/vendor/` mirror via `go -C test mod vendor`, drop only untracked README copies via `git clean -f -- 'test/vendor/**/README.md'`, and stage any legitimately added or updated `test/vendor/` code mirrors so `hack/verify-gomod.sh` and `-mod=vendor` builds stay green).
- **Deep-dive narrative:** Put cross-package flows and deployment/test topology in [docs/architecture.md](./docs/architecture.md); keep `EGM.md` terse.
- **Keep co-located docs in sync:** Whenever you change behavior, flags, invariants, or interfaces under `pkg/`, `cmd/`, or `proto/`, update the co-located `README.md` (and `EGM.md` or `docs/architecture.md` for cross-package changes) in the same PR so individual prompts do not need to repeat this rule.
- **License header required:** Every non-vendored file checked by `hack/boilerplate/boilerplate.py` must include the matching Apache-2.0 header template in `hack/boilerplate/boilerplate.<ext>.txt` (`.go`, `.md`, `.sh`, `.py`, `.yaml`, `Makefile`, `Dockerfile`; replace `YEAR` with the current year). For `.md` files with leading YAML frontmatter (such as `.agents/skills/*/SKILL.md`), `boilerplate.py` strips the `--- ... ---` block and enforces the 15-line header in `hack/boilerplate/boilerplate.md.txt` immediately below it. Note `boilerplate.py` skips paths containing `.git`, `vendor`, `hack/boilerplate/test`, or `bin` as substrings (so `.github/PULL_REQUEST_TEMPLATE.md` is intentionally unheadered).

## Build, Test & Verify Commands
- Pass `SKIP_VAR=true` for local non-cluster `verify`/`unit-test`/`sanity-test` runs to skip parse-time `kubectl`, `gcloud`, and `docker buildx` calls (`Makefile:73-157`). Do **not** pass `SKIP_VAR=true` when building named binaries: `Makefile:125-132` (`LDFLAGS` and `*_BINARY` names) sits inside the same guard, so `SKIP_VAR=true make all` compiles all 4 entry points into `bin/main` (each overwriting the previous) without `-X main.version`/`-s -w` stamping.
- Build binaries: `make all` (or `make driver`, `make sidecar-mounter`, `make webhook`, `make metadata-prefetch`, `make build-e2e-test`).
- Unit tests: `SKIP_VAR=true make unit-test` (runs `go test -v -mod=vendor -timeout 30s -cover` on `pkg/...` packages with test files to avoid Go 1.25 covdata issue `#75031`, runs `go test -v -mod=vendor -race -timeout 30s -count=1 ./pkg/util`, then `cd test && go test -mod=readonly -v -timeout 30s -cover ./e2e/utils/`).
- Sanity tests: `SKIP_VAR=true make sanity-test` (`cd test && go test -mod=readonly -v -timeout 30s "./sanity/" -run TestSanity`).
- Single package: `go test -mod=vendor -v ./pkg/<pkg>/...`.
- Verify suite (CI & Prow): `SKIP_VAR=true make verify` (runs `verify-boilerplate.sh`, `verify-gofmt.sh`, `verify-govet.sh`, Python unit tests for `verify-{oss-hygiene,layers,escape-hatches}.py`, blocking `verify-oss-hygiene.py`, `verify-layers.py`, and `verify-escape-hatches.py`, advisory `verify-readme-sync.sh`, and `verify-gomod.sh`; `verify-golint.sh` is intentionally omitted from `verify-all.sh`).
- **Boilerplate caveat:** `hack/boilerplate/boilerplate.py` always exits `0` and prints failing paths to stdout; treat pass as empty stdout (`test -z "$(python3 hack/boilerplate/boilerplate.py --rootdir=.)"`). `hack/verify-boilerplate.sh` invokes `python3` directly.
- **`verify-gomod.sh` caveat:** Runs `go mod tidy` and `go mod vendor` in both `.` and `test/` and fails on any `git diff`. Check `git status` after running `make verify`.
- **Two Go modules:** Root uses `-mod=vendor`; any `go` command inside `test/` must pass `-mod=readonly`.

## Package Verification Matrix (Human-Maintained)
*(Note: GitHub CI does not validate this prose table; refresh it during periodic audits alongside the commit-pinned stamp above.)*

| Package / Area | Unit Tests | Fuzz / `-race` Status | Layer / Hygiene Gate |
| :--- | :--- | :--- | :--- |
| `pkg/util` | Present | `-race` enforced in `unit-test`; fuzzing absent `(not enforced)` | Pure leaf (`verify-layers.py`) |
| `pkg/profiles/util` | Present | `-race` not wired in unit runner `(not enforced)` | Pure leaf (`verify-layers.py`) |
| `pkg/util/goclientobjectcommands`, `pkg/cloud_provider/metadata` | Absent `(not enforced)` | `-race` not wired in unit runner `(not enforced)` | Pure leaf (`verify-layers.py`) |
| `pkg/webhook` | Present | Fuzzing absent `(not enforced)` | Isolated (`verify-layers.py`) |
| `cmd/webhook`, `cmd/csi_driver`, `cmd/sidecar_mounter`, `cmd/metadata_prefetch` | Absent `(not enforced)` | `-race` not wired in unit runner `(not enforced)` | `cmd/webhook` isolated (`verify-layers.py`) |
| `pkg/sidecar_mounter` | Present | Mount-option & `file-cache-medium` fuzzing absent `(not enforced)` | `CODEOWNERS` locked |
| `pkg/profiles`, `pkg/metrics`, `pkg/cloud_provider/clientset`, `pkg/cloud_provider/storage` | Present | `-race` not wired in unit runner `(not enforced)` | `pkg/` never imports `cmd/` (`verify-layers.py`) |
| `pkg/cloud_provider/auth` | Absent `(not enforced)` | `-race` not wired in unit runner `(not enforced)` | `pkg/` never imports `cmd/` (`verify-layers.py`) |
| `pkg/csi_driver`, `pkg/csi_mounter` | Present | `-race` not wired in unit runner `(not enforced)` | `pkg/` never imports `cmd/` (`verify-layers.py`) |

## High-Risk Paths (Review Carefully)
- EmptyDir symlink/TOCTOU guards & FD handoff: `pkg/util/safe_emptydir.go`, `pkg/util/fdchannel.go`, `pkg/csi_mounter/csi_mounter.go`, `pkg/metrics/metrics.go`.
- Privileged mounts, sidecar PSS, and disallowed flags: `pkg/webhook/sidecar_spec.go`, `pkg/webhook/mutatingwebhook.go`, `pkg/sidecar_mounter/sidecar_mounter_config.go`, `pkg/csi_driver/shared_mount.go`.
- Proto/API contracts & CI harnesses: `proto/mounter/mounter.proto`, `Makefile`, `hack/`, `.github/`, `.prow/`.

## CI & Contribution
- GitHub CI (`.github/workflows/ci.yml`) runs `build`, `unit-test`, `sanity-test`, and `verify`; Prow (`.prow/presubmit.yaml`) runs `gcs-fuse-csi-{unit,sanity,verify,build-all,build-e2e}`.
- Never include internal URLs, internal issue IDs, or private identifiers in commits or docs. Follow `CONTRIBUTING.md`.
