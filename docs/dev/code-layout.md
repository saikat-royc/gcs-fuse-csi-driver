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

# Code Layout & Package Layering

Directory map and key import boundaries for `gcs-fuse-csi-driver`. See [docs/architecture.md](../architecture.md) for runtime Mount and FD-handoff sequences, and [EGM.md](../../EGM.md) for system invariants.

## Top-Level Directories

| Directory | Purpose |
| :--- | :--- |
| `cmd/` | Four binary entry points (`csi_driver`, `sidecar_mounter`, `webhook`, `metadata_prefetch`). |
| `pkg/` | Core driver, sidecar, webhook, profiles, metrics, cloud-provider clients, and OS/security utilities. |
| `proto/` | Shared-node `mounter.Mounter` protobuf/gRPC contract. |
| `hack/` | Verification, boilerplate, formatting, and repository hygiene scripts. |
| `deploy/` | Kustomize manifests and overlays. |
| `test/` | Separate Go module (`-mod=readonly`) containing sanity and E2E suites. |
| `docs/` | Architecture, development, known-issues, troubleshooting, and developer reference docs. |
| `examples/` | Sample Kubernetes workloads and storage configs. |
| `vendor/` | Vendored dependencies for the root Go module (`-mod=vendor`). |
| `.agents/` | Checked-in repository agent skills (for example `maintain-docs`). |
| `.github/`, `.prow/` | GitHub Actions workflows, `CODEOWNERS`, and Prow presubmit configs. |

## Package Layering Diagram

Derived from `go list -mod=vendor -json ./pkg/... ./cmd/...`. This diagram shows **15 key edges (not exhaustive; [`hack/verify-layers.py`](../../hack/verify-layers.py) enforces only the blocked rules listed below)**.

```mermaid
flowchart TD
  subgraph BIN[Binaries - cmd/]
    C_DRV[cmd/csi_driver]
    C_SM[cmd/sidecar_mounter]
    C_WH[cmd/webhook]
    C_MP[cmd/metadata_prefetch]
  end

  subgraph RT[Runtime & Driver - pkg/]
    P_DRV[pkg/csi_driver]
    P_CM[pkg/csi_mounter]
    P_SM[pkg/sidecar_mounter]
    P_PROF[pkg/profiles]
    P_WH[pkg/webhook]
  end

  subgraph LEAF[Pure Leaf Packages]
    L_UTIL[pkg/util]
    L_GOC[pkg/util/goclientobjectcommands]
    L_PUTIL[pkg/profiles/util]
    L_META[pkg/cloud_provider/metadata]
  end

  C_DRV --> P_DRV
  C_DRV --> P_CM
  C_DRV --> P_PROF
  C_SM --> P_SM
  C_SM --> P_DRV
  C_WH --> P_WH
  P_DRV --> P_PROF
  P_DRV --> P_WH
  P_CM --> P_SM
  P_CM --> P_PROF
  P_SM --> P_DRV
  P_WH --> L_UTIL
  P_WH --> L_PUTIL
  P_PROF --> L_PUTIL
  P_PROF --> L_UTIL
```

## Blocked Import Rules (`hack/verify-layers.py`)

The following boundaries are enforced mechanically in CI by [`hack/verify-layers.py`](../../hack/verify-layers.py) (unit-tested in [`hack/test_verify_layers.py`](../../hack/test_verify_layers.py)):

1. **Pure leaf packages import zero internal repo packages:** `pkg/util`, `pkg/util/goclientobjectcommands`, `pkg/profiles/util`, and `pkg/cloud_provider/metadata`.
2. **Webhook isolation:** `pkg/webhook` imports only `pkg/util` and `pkg/profiles/util` from within this repo.
3. **No runtime coupling from profiles or webhook binary:** `pkg/profiles` and `cmd/webhook` never import `pkg/csi_driver`, `pkg/csi_mounter`, or `pkg/sidecar_mounter`.
4. **No upward dependency from libraries:** nothing under `pkg/` imports `cmd/`.
5. **Top-level directory allowlist:** unexpected top-level directories fail `verify-layers.py` until intentionally registered.
