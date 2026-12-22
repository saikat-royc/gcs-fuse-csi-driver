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

# pkg/sidecar_mounter

## Overview
Sidecar runtime (`package sidecarmounter`) that receives the `/dev/fuse` file descriptor and JSON `MountConfig` over a Unix domain socket, writes `config.yaml`, spawns `gcsfuse`, tracks startup readiness via a status pipe, proxies Prometheus metrics, and optionally runs a local OAuth token server for `hostNetwork` Pods. Also contains an unwired `mounter.Mounter.Mount` gRPC server (`mounter_server.go`, no production caller in current binaries).

## Interface
- Mounter & RPC (`sidecar_mounter.go`, `mounter_server.go`): `Mounter`, `New`, `(*Mounter).Mount`, `(*Mounter).MountToNode`, `StartTokenServer`, `(*Mounter).SetupTokenAndStorageManager`, `MounterServer`, `NewMounterServer`, `(*MounterServer).Mount`.
- Config & flags (`sidecar_mounter_config.go`): `GCSFuseAppName` (`"gke-gcs-fuse-csi"`), `TempDir` (`"/temp-dir"`), `TokenFileName` (`"token.sock"`), `KernelParamsFileConfigFlag` (`"file-system:kernel-params-file"`), `MountConfig`, `(*MountConfig).EnsureErrWriter`, `DisallowedFlags`, `NewMountConfig`, `ReadDriverFlagsForDefaulting`, `StartCloudProfiler`.
- Startup probe & error logging (`startup_probe.go`, `logger.go`): `RemoveStaleReadyFiles`, `CheckStartupProbe`, `NewErrorWriter` (`Write`, `WriteMsg`, `Clean`).

## Invariants
- `Mount` passes `/dev/fuse` as `ExtraFiles[0]` (mount point `"/dev/fd/3"`) and the status pipe write end as `ExtraFiles[1]` with `GCSFUSE_STATUS_FD=4` (`sidecar_mounter.go:Mount`; `startup_probe.go:38-39`).
- Closes `statusW` after `cmd.Start()` so the status pipe hits EOF on `gcsfuse` exit, and closes `fuseFile` via `(*os.File).Close()` to disarm its GC finalizer and prevent double-closing recycled FDs (`sidecar_mounter.go:Mount`). `NewMountConfig` closes received `fd` on error when `!success && fd >= 0` (`sidecar_mounter_config.go:NewMountConfig`).
- `MounterServer.Mount` passes both RPC `ctx` (which bounds `WaitForPathMounted`; cancellation before the mount succeeds triggers `processCancel()` and `forceKillCmd`) and `ms.serverCtx` (which governs daemon lifetime after mount succeeds) into `MountToNode` (`mounter_server.go:103`; `sidecar_mounter.go:210-300`). Reads defaulting flags from `webhook.SidecarContainerTmpVolumeMountPath` (not `ms.tmpDir`) (`mounter_server.go:79`).
- `prepareMountCommand` terminates flags with `"--"` before positional `BucketName` and `mountPoint`, binds with `numactl` only when `GcsFuseNumaNode >= 0` and `numactlAllowed` succeeds, and sets `GOMEMLIMIT` when `EnableAutoGoMemLimit` applies (`sidecar_mounter.go`).
- `forceKillCmd` (used only in `MountToNode`, `sidecar_mounter.go:281,294`) waits up to `gracefulKillGracePeriod` (`5s`) on `cmdDone` before calling `cmd.Process.Kill()` to avoid signaling recycled PIDs. Default sidecar `Mount` uses an inline goroutine (`sidecar_mounter.go:144-155`) that sleeps `5s`, reads `cmd.ProcessState` without synchronization, and calls `cmd.Process.Kill()` (not PID-reuse-safe).
- `prepareMountArgs` drops CLI-form `DisallowedFlags` (`log-file`, `log-format`, `o`, `cache-dir`, `temp-dir`, `config-file`, `foreground`, `key-file`, `token-url`, `reuse-token-from-url`, `prometheus-port`, `kernel-params-file`, `file-system:kernel-params-file`), keeping `"o"` only when `SharedMountPoint != ""`; the 5 renamed config-file keys (`logging:file-path`, `logging:format`, `gcs-auth:key-file`, `gcs-auth:token-url`, `gcs-auth:reuse-token-from-url`) bypass `DisallowedFlags[f]` as noted in the comment above `DisallowedFlags`, whereas matching keys (`o`, `cache-dir`, `temp-dir`, `config-file`, `foreground`, `prometheus-port`, `file-system:kernel-params-file`) are dropped. Validates `AutoGoMemLimitRatio` in `(0, 1]` and increments an unsynchronized package-level `prometheusPort` starting at `62990` (or `0` when `util.DisableMetricsForGKE` is true) (`sidecar_mounter_config.go:113-135,242-310`).
- `mergeFlags` preserves keys already present in `mountConfigFlagMap`, filling only missing keys from `driverFlagMap` (`sidecar_mounter_config.go:mergeFlags`).
- `readMountOutcome` returns `nil` only on `codes.OK`; `watchMountOutcome` never writes failures into the error file (CSI driver treats non-stderr text as an internal error) (`startup_probe.go:77-80`). `CheckStartupProbe` passes when every volume subdir contains `util.ReadyFileName` (`startup_probe.go`).
- `waitForGcsfuseExit` waits for `outcomeDone` before removing the ready file and suppresses `ErrWriter` output for `signal: terminated` and `signal: killed` (`sidecar_mounter.go`).
- `newMetricsProxyHandler` enforces a `5s` timeout, drains up to `4 KiB` on non-200 responses, and disables HTTP compression (`sidecar_mounter.go`).

## Side Effects
- Dials Unix socket `sp`, receives FD and JSON `MountConfig` via `util.RecvMsg`, unlinks `sp` (ignoring `ENOENT`), writes `config.yaml` with mode `0o400`, and runs `numactl`/`gcsfuse` subprocesses (`sidecar_mounter_config.go`, `sidecar_mounter.go`).
- Mutates process `GOMEMLIMIT`, optionally calls `profiler.Start` once via `sync.Once`, and spawns goroutines for `forceKillCmd` (`MountToNode`) or inline kill (`Mount`), `watchMountOutcome`, `waitForGcsfuseExit`, `collectMetrics` (Unix socket HTTP proxy at `<TempDir>/<metrics.SocketName>`), optional `StartTokenServer` (Unix socket `token.sock` reading K8s SA token, querying GCE metadata, and calling STS `V1.Token`), and debug/trace 30s ticker monitors (tickers are never stopped) (`sidecar_mounter.go`).
- Appends errors to `util.ErrorFileName` (`O_APPEND|O_CREATE|O_WRONLY`, `0o644`), creates/removes `util.ReadyFileName`, and creates `<BufferDir>/temp-dir` (`logger.go`, `startup_probe.go`, `sidecar_mounter.go`).
- Invokes GCS bucket access checks (skipped for `"_"` multi-bucket) and clears `ErrWriter` before starting `gcsfuse` (`sidecar_mounter.go`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/sidecar_mounter/...`
- Run full unit suite: `make unit-test`
