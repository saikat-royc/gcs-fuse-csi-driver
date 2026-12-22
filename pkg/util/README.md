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

# pkg/util

## Overview
Shared low-level utilities (`package util`) providing `SCM_RIGHTS` Unix-socket FD passing, `O_NOFOLLOW` emptyDir traversal and unlink guards, kernel-parameter monitoring and `max_pages_limit` management, mount-option parsing, bucket/endpoint validation, per-volume locks, and state tracking.

## Interface
- FD passing (`fdchannel.go`): `SendMsg(via net.Conn, fd int, msg []byte) error`, `RecvMsg(via net.Conn) (int, []byte, error)`.
- Kernel parameters (`kernel_params_contract.go`, `kernel_params_monitoring.go`): `ParamName` (`MaxReadAheadKb`, `MaxBackgroundRequests`, `CongestionWindowThreshold`), `KernelParam`, `KernelParamsConfig`, `ProcSysFsFuseMaxPagesLimitPath` (default `"/host-proc-sys-fs/fuse/max_pages_limit"`), `FuseMaxMaxPagesUpdateSupported`, `ReadFuseMaxPagesLimit`, `SetFuseMaxPagesLimit`, `MonitorKernelParamsFile`, `MountUsingElevatedFuseMaxPagesLimit`.
- Safe emptyDir (`safe_emptydir.go`): `EmptyDirVolumesSubdir` (`".volumes"`), `MaxEmptyDirReadBytes` (`64 * KiB`), `ErrSymlinkDetected`, `IsSymlinkError`, `SplitDirAtEmptyDirAnchor`, `OpenDirNoFollow`, `OpenEmptyDirVolume`, `SafeUnlinkAt`, `SafeReadFileNoFollow`, `SafeUnlinkFileNoFollow`.
- Common helpers (`util.go`): constants (`KiB`, `MiB`, `TrueStr`, `FalseStr`, `ConfigFileName`, `ErrorFileName`, `ReadyFileName`, `GCSFuseKernelParamsFileName`, `MounterPodNamePrefix`, `KubeletDir`, `KubeletPluginsGCSFuseDir`, sidecar/mount-option keys), `ConvertLabelsStringToMap`, `ParseEndpoint`, `ParsePodIDVolumeFromTargetpath`, `PrepareEmptyDir`, `GetSocketBasePath`, `CheckAndDeleteStaleFile`, `FetchK8sTokenFromFile`, `ParseVolumeID`, `ValidateBucketName`, `GetZonesForALocation`, `IsGKEIdentityProvider`, `ParseBool`, `GetCloudProfilerServiceVersion`, `IsDirMounted`, `WaitForPathMounted`, `CeilDiv64`, `PrepareSharedMountOptions`, `CheckForKernelReader`, `PrepareSidecarMountOptions`, `ApplySysfsConfig`, `IsManagedSidecarImage`, `IsStrictManagedSidecarImage`, `IsSidecarVersionSupportedForGivenFeature`.
- Concurrency (`volume_lock.go`, `volume_state_store_lock.go`): `VolumeOperationAlreadyExistsFmt`, `VolumeLocks` (`NewVolumeLocks`, `TryAcquire`, `Release`), `VolumeStateStore` (`NewVolumeStateStore`, `Size`, `Store`, `Load`, `LoadOrStore`, `Delete`), `VolumeState`, `GCSFuseKernelParamsMonitor`.
- Subdirectory: [goclientobjectcommands](./goclientobjectcommands/README.md) - `O_DIRECT` readonly file open/close helpers (`package goclientobjectcommands`).

## Invariants
- `SendMsg` and `RecvMsg` require `*net.UnixConn`. `RecvMsg` uses fixed 5000-byte payload and `CmsgSpace(4)` buffers and indexes `msgs[0]`/`fds[0]` without length checks (`fdchannel.go`).
- `KernelParamsConfig` JSON tags, field types, and `ParamName` values form a shared contract between `gcsfuse` and the CSI driver (`kernel_params_contract.go`).
- `validateParamValue` enforces base-10 `int64` bounds: `max-read-ahead-kb` `[0, 1048576]`, `fuse-max-background-requests` `[1, 1000]`, `fuse-congestion-window-threshold` `[0, 1000]`; unknown parameters fail closed (`kernel_params_monitoring.go`). Symlink/parse errors stop `MonitorKernelParamsFile`.
- `MountUsingElevatedFuseMaxPagesLimit` holds `fuseMaxMaxPagesMu` across read, conditional raise, callback, and deferred restore when `origLimit < targetLimit` (`kernel_params_monitoring.go`).
- `validatePathComponent` rejects `""`, `"."`, `".."`, and path separators. `OpenDirNoFollow` and `OpenEmptyDirVolume` traverse every component with `O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC` and report symlinks via `Fstatat(AT_SYMLINK_NOFOLLOW)` as `ErrSymlinkDetected`; callers must close returned FDs (`safe_emptydir.go`).
- `SafeReadFileNoFollow` opens leaves with `O_RDONLY|O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC`, verifies `S_IFREG`, and caps reads at `maxBytes` (default `64 * KiB`) (`safe_emptydir.go`).
- `SplitDirAtEmptyDirAnchor` anchors at the first `"gke-gcsfuse-tmp"`, else `".volumes"`, else the cleaned full path (`safe_emptydir.go`).
- `PrepareEmptyDir` rejects symlinks at `.volumes` or `<volumeName>` even when `createEmptyDir == false` (`util.go`).
- `ValidateBucketName` accepts `"_"` sentinel or 3 to 222 chars matching `validBucketNameRegex` (max 63 chars if no dots, or 1 to 63 chars per label). `ParseBool` accepts only exact `"True"`, `"true"`, `"False"`, `"false"`. `ParseEndpoint` accepts only `"unix"` and `"tcp"` (fatal otherwise) (`util.go`).
- `prepareMountOptions` allows only `rw`/`ro` and `exec`/`noexec`/`atime`/`noatime`/`sync`/`async`/`dirsync` under `o=`, and validates `read_ahead_kb` and `node_fuse_max_request_limit_kb` (`util.go`).
- `VolumeStateStore` guards its internal map with `sync.RWMutex`, lazily initializes zero-value instances on write, counts `nil` `*VolumeState` values and `""` keys as present entries matching Go map semantics, leaves `Size()` unchanged on overwrite or missing-key `Delete`, and keeps `Size() >= 0` across concurrent calls (`volume_state_store_lock.go`).

## Side Effects
- `SendMsg`/`RecvMsg` duplicate the socket FD via `conn.File()` and call `syscall.Sendmsg`/`Recvmsg` with `SCM_RIGHTS` (`fdchannel.go`).
- `SetFuseMaxPagesLimit` and `MountUsingElevatedFuseMaxPagesLimit` write `/host-proc-sys-fs/fuse/max_pages_limit` and restore on defer. `checkAndApplyKernelParams` reads `kernel-params.json` via `SafeReadFileNoFollow` and writes `/sys/class/bdi/<maj>:<min>/read_ahead_kb` and `/sys/fs/fuse/connections/<minor>/{max_background,congestion_threshold}` (`kernel_params_monitoring.go`).
- `OpenEmptyDirVolume`/`PrepareEmptyDir` create dirs (`0o750`) via `os.MkdirAll` and `unix.Mkdirat` when `create == true`; `SafeUnlinkAt`/`SafeUnlinkFileNoFollow` unlink via `unix.Unlinkat` (`safe_emptydir.go`, `util.go`).
- `ParseEndpoint` deletes Unix socket files when `cleanupSocket == true` and calls `klog.Fatal`/`Fatalf` on error; `ApplySysfsConfig` spawns a goroutine running `mountpoint -d` and writing `/sys/class/bdi/<dev>/<key>`; `GetZonesForALocation` calls GCE Compute APIs (`util.go`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/util/...`
- Run with race detector: `go test -mod=vendor -race -count=1 -v ./pkg/util` (also enforced by `SKIP_VAR=true make unit-test`)
- Run full unit suite: `make unit-test`
