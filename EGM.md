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

# gcs-fuse-csi-driver Blueprint

> Top-level Elephant-Goldfish Model (EGM) root blueprint. Root `README.md` stays untouched as the human project landing page; see [AGENTS.md](./AGENTS.md) for repo rules and [docs/architecture.md](./docs/architecture.md) for end-to-end flows.

## System Overview
Kubernetes CSI driver (`gcsfuse.csi.storage.gke.io`) that mounts Cloud Storage buckets as POSIX filesystems via `gcsfuse` running in an unprivileged Pod sidecar (default). A partial shared-node mounter implementation exists in library code but is disabled and unwired in current binaries.

## Subdirectories & System Boundaries
- [pkg/](./pkg/README.md) - Core driver, mounter, sidecar, webhook, profiles, metrics, cloud-provider clients, and OS/security utilities.
- [cmd/](./cmd/README.md) - Four binary entry points (`csi_driver`, `sidecar_mounter`, `webhook`, `metadata_prefetch`).
- [proto/](./proto/README.md) - Shared-node `mounter.Mounter` gRPC/protobuf service contract.
- [docs/architecture.md](./docs/architecture.md) - End-to-end Pod/mount/FD-handoff sequence, `deploy/` overlays, and `test/` layout.
- [docs/dev/code-layout.md](./docs/dev/code-layout.md) - Directory map, package-layering diagram, and rules enforced by `hack/verify-layers.py`.
- [docs/issues/README.md](./docs/issues/README.md) - Authoritative compact acceptance-criteria contract schema (`## Scope` + `## Criteria`; waives multi-section design-doc prose), lifecycle, and template for spec-first PRs.
- [.agents/skills/maintain-docs/SKILL.md](./.agents/skills/maintain-docs/SKILL.md) - Extensible canonical doc map and update rules.
- [AGENTS.md](./AGENTS.md) - Repository agent rules, naming convention, Package Verification Matrix, and exact verification commands.

## Global Invariants
- Never modify root `README.md`, `vendor/`, or `test/vendor/` during EGM bootstrap or drift checks.
- All privileged emptyDir socket/file operations between CSI node driver and tenant Pod volumes must use component-wise `O_NOFOLLOW` traversal and pinned directory FDs (`pkg/util/safe_emptydir.go`, `pkg/csi_mounter/csi_mounter.go`, `pkg/metrics/metrics.go`).
- Sidecar containers run non-root (`UID/GID 65534`), read-only rootfs, all capabilities dropped (except `CAP_SYS_NICE` under NUMA pinning), and strip CLI-form privileged `gcsfuse` flags (the 5 renamed config-file keys `logging:file-path`, `logging:format`, `gcs-auth:key-file`, `gcs-auth:token-url`, and `gcs-auth:reuse-token-from-url` bypass `DisallowedFlags`; identical keys such as `o`, `cache-dir`, `temp-dir`, `config-file`, `foreground`, `prometheus-port`, and `file-system:kernel-params-file` are dropped; see `pkg/webhook/sidecar_spec.go`, `pkg/sidecar_mounter/sidecar_mounter_config.go`).
- Every non-vendored `.md` file checked by `hack/boilerplate/boilerplate.py` (excluding `skipped_dirs` substrings `.git`, `vendor`, `hack/boilerplate/test`, `bin`) must include the exact 15-line Apache-2.0 header from `hack/boilerplate/boilerplate.md.txt` (immediately below optional leading YAML frontmatter).
- Blocking repository checks in `hack/verify-all.sh`: `hack/verify-oss-hygiene.py`, `hack/verify-layers.py`, and `hack/verify-escape-hatches.py` (plus advisory `hack/verify-readme-sync.sh`).
- Two separate Go modules exist: root (`-mod=vendor`) and `test/` (`-mod=readonly`).

## Global Side Effects
- Opens `/dev/fuse` and mounts FUSE filesystems; writes `/sys/class/bdi/*`, `/sys/fs/fuse/connections/*`, `/host-proc-sys-fs/fuse/max_pages_limit`, and `/etc/iproute2/rt_tables` (multi-NIC).
- Mutates Kubernetes Pods, PVs, Events, Leases, and calls GCS, Storage Control, Cloud Monitoring (V1 profiles), GCE Compute/Metadata, STS, and IAM Credentials APIs.
- Exposes Unix domain sockets (`socket`, `metrics.sock`, `token.sock`), HTTP `/metrics`, `/readyz`, `/inject`, `/healthz/leader-election`, and optional pprof (`localhost:6060`). (`mounter.sock` is defined for the unwired shared-mount mode.)

## System Verification
- Run: `SKIP_VAR=true make verify && SKIP_VAR=true make unit-test && SKIP_VAR=true make sanity-test && make all` (use `SKIP_VAR=true` for verify/tests to skip parse-time `kubectl`/`gcloud`/`docker buildx` calls; omit it for `make all` so `Makefile:125-132` sets `LDFLAGS` and distinct `*_BINARY` names).
