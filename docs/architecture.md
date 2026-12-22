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

# Architecture Overview

Deep-dive narrative complementing the terse root blueprint in [EGM.md](../EGM.md). Subsystem symbol contracts live in `pkg/*/README.md`, `cmd/README.md`, and `proto/README.md`.

## End-to-End Sidecar Mount Flow (Default Mode)

1. **Pod Admission (`cmd/webhook` -> `pkg/webhook`):**
   - On `admissionv1.Create`, `SidecarInjector.Handle` checks `gke-gcsfuse/volumes`, rejects mixed shared/standard mounts, and injects `gke-gcsfuse-sidecar` (native init container on supported clusters `>= 1.29.0`, else regular container) plus optional `gke-gcsfuse-metadata-prefetch`.
   - Sidecar runs under Restricted PSS (`UID/GID 65534`, `ReadOnlyRootFilesystem: true`, drop `ALL`, `RuntimeDefault` seccomp; `CAP_SYS_NICE` + `Unconfined` seccomp if NUMA pinning enabled) with a startup probe calling `/gcs-fuse-csi-driver-sidecar-mounter --startup-probe` (1-hour budget).
   - Shared emptyDir volumes (`gke-gcsfuse-tmp`, `gke-gcsfuse-buffer`, `gke-gcsfuse-cache`) are attached. For `hostNetwork` Pods with `ShouldInjectSAVolume`, a projected SA token volume is added; file-based OIDC credential ConfigMaps are rejected on `hostNetwork: true` Pods.
   - Under Profiles V1, `ModifyPodSpecForGCSFuseProfiles` adds scheduling gate `gke-gcsfuse/bucket-scan-pending` until the controller scanner completes. Under Profiles V2, the webhook syncs `VolumeAttributes["gke-gcsfuse/storage-class-name"]` on PVs and skips the scheduling gate.

2. **CSI `NodePublishVolume` & `/dev/fuse` Handoff (`cmd/csi_driver` -> `pkg/csi_driver` -> `pkg/csi_mounter`):**
   - `nodeServer.NodePublishVolume` validates the bucket name, acquires a per-`targetPath` lock, enforces `rate.NewLimiter(2, 20)`, resolves mount options (joining user/SC/profile options, filtering disallowed flags, checking Istio/TPU v6e DirectPath eligibility for `enable-grpc-by-default`), and calls `MountWithProfile` or `Mount`.
   - `csimounter.Mounter.mount` opens `/dev/fuse` (`O_RDWR`, `0o644`), invokes `MountSensitiveWithoutSystemdWithMountFlags(..., []string{"--internal-only"})` (optionally elevating `fuseMaxPagesLimit`), and applies sysfs BDI settings.
   - `createSocket` pins `.volumes` and `.volumes/<vol>` with `O_NOFOLLOW` via `util.OpenEmptyDirVolume`, unlinks any stale `socket` on the pinned FD, `fchown`s dirs to `65534:65534`, creates a short symlink under `fuseSocketDir` for metrics lookup, binds `/proc/self/fd/<volDirFd>/socket` (with `SetUnlinkOnClose(false)`), verifies `S_IFSOCK` via `Fstatat(AT_SYMLINK_NOFOLLOW)`, `fchownat`s the socket, and then unlinks stale `config.yaml`/`error`/`ready`/`kernel-params.json` files on the pinned FD.
   - `startAcceptConn` waits (up to 1 hour) for the sidecar to connect, computes deferred V2 cache splits if needed, and transfers the `/dev/fuse` FD and JSON `MountConfig` over `SCM_RIGHTS` (`util.SendMsg`).

3. **Sidecar Runtime & `gcsfuse` Lifecycle (`cmd/sidecar_mounter` -> `pkg/sidecar_mounter`):**
   - `NewMountConfig` dials each `<volumeBasePath>/*/socket`, receives the FD and JSON `MountConfig` (`util.RecvMsg`), unlinks the socket, runs `prepareMountArgs()` (strips CLI-form `DisallowedFlags` and matching config-file keys `o`/`cache-dir`/`temp-dir`/`config-file`/`foreground`/`prometheus-port`/`file-system:kernel-params-file`; the 5 renamed keys `logging:file-path`, `logging:format`, `gcs-auth:key-file`, `gcs-auth:token-url`, and `gcs-auth:reuse-token-from-url` pass through), then runs `mergeFlags()` (driver `flags-for-defaulting` are not filtered), and writes `config.yaml` (`0o400`).
   - `Mounter.Mount` starts the optional host-network token server (`token.sock`), checks bucket access (skipped for `"_"` multi-bucket), creates a status pipe, and executes `gcsfuse` (optionally under `numactl`) with `/dev/fuse` at `ExtraFiles[0]` (`/dev/fd/3`) and the status pipe write end at `ExtraFiles[1]` (`GCSFUSE_STATUS_FD=4`).
   - `fuseFile.Close()` runs after `cmd.Start()` to disarm GC finalizers and avoid double-closing recycled FDs. `watchMountOutcome` writes `ready` on `codes.OK`; `CheckStartupProbe` succeeds once every volume subdir has `ready`.
   - `collectMetrics` exposes a Unix-socket HTTP proxy (`metrics.sock`) to `localhost:<prometheus-port>/metrics`; `waitForGcsfuseExit` cleans up `ready` and logs errors to `error`. On `NodeUnpublishVolume`, `CleanupSocket` unlinks the socket via `SafeUnlinkFileNoFollow` and unmounts with backoff.

## Shared Node Mount Mode (Partial / Unwired)
- Disabled and not wired in current binaries: `SharedMountOptions.Enabled` is hardcoded `false` in `cmd/csi_driver/main.go`, `cmd/sidecar_mounter/main.go` defines no `--enable-shared-mount` flag (despite `shared_mount.go` passing it in `Args`), `NewMounterServer` has no production caller, and `gcs_fuse_driver.go:264` passes `nil` for the gRPC `MounterServer`.
- Library pieces exist: `ControllerPublishVolume` can build a privileged per-(node, volume) mounter Pod spec, and `MounterServer.Mount` calls `MountToNode(ctx, ms.serverCtx, &mc)` (RPC `ctx` bounds `WaitForPathMounted` and cancels/kills `gcsfuse` if mounting fails before completion; `ms.serverCtx` governs daemon lifetime only after the mount succeeds). `NodePublishVolumeForSharedMount` verifies matching `ServiceAccountName`/`FSGroup` and bind-mounts the staging path.

## Deployment & Test Layout
- `deploy/`: Kustomize bases (`base/controller`, `base/node`, `base/setup`, `base/webhook`) and overlays (`overlays/stable`, `overlays/dev`, `overlays/gcsfuse_kernel_params`, `overlays/sidecar_bucket_access_check`), plus `install-kustomize.sh` and `images/stable/`.
- `test/`: Separate Go module (`test/go.mod`, always pass `-mod=readonly`).
  - `test/sanity/`: CSI sanity suite (`csi-test/v5/pkg/sanity`), run via `make sanity-test`.
  - `test/e2e/`: 23 Ginkgo e2e testsuites (`test/e2e/testsuites/`), `perf_threshold.json`, helpers (`test/e2e/utils/`), and cluster runners (`run-e2e-local.sh`, `run-e2e-ci.sh`).
- CI: `.github/workflows/ci.yml` (`build`, `unit-test`, `sanity-test`, `verify`) and `.prow/presubmit.yaml` (`unit`, `sanity`, `verify`, `build-all`, `build-e2e`).
