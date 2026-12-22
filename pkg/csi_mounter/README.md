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

# pkg/csi_mounter

## Overview
Linux `mount.Interface` implementation (`package csimounter`) that opens `/dev/fuse`, invokes the FUSE mount, creates a Unix domain socket inside the pod's `gke-gcsfuse-tmp` emptyDir volume directory, coordinates per-Pod profile cache splitting, and hands off the `/dev/fuse` file descriptor plus JSON `MountConfig` to the sidecar mounter.

## Interface
- `Mounter` (`csi_mounter.go:Mounter`): Embeds `mount.MounterForceUnmounter` and manages `fuseSocketDir`, `mux`, `profileMu`, and `podProfiles`.
- `New(mounterPath, fuseSocketDir string) (mount.Interface, error)` (`csi_mounter.go:New`): Wraps `mount.New(mounterPath)` and asserts `mount.MounterForceUnmounter`.
- `(*Mounter).Mount(source, target, fstype string, options []string) error` (`csi_mounter.go:Mount`): Standard mount entrypoint without profile cache tracking.
- `(*Mounter).MountWithProfile(source, target, fstype string, options []string, profile *profiles.ProfileConfig) error` (`csi_mounter.go:MountWithProfile`): Enables Pod-level cache tracking when `profile.NeedsPodCacheTracking()` is true.
- `(*Mounter).Unmount(target string) error` / `(*Mounter).UnmountWithForce(target string, umountTimeout time.Duration) error` (`csi_mounter.go:Unmount`, `csi_mounter.go:UnmountWithForce`): Delegate directly to `mount.MounterForceUnmounter`.
- `(*Mounter).CleanupSocket(target string)` (`csi_mounter.go:CleanupSocket`): Unlinks the emptyDir socket via `util.SafeUnlinkFileNoFollow` and removes the short symlink in `fuseSocketDir`.
- Test seams (unexported): `fchownFunc` and `fchownatFunc` (`csi_mounter.go:48-51`) allow unit tests to run `createSocket` without `CAP_CHOWN`.

## Invariants
- Validates `source` (`util.ValidateBucketName`) and verifies `filepath.IsAbs(target)` before opening `/dev/fuse` or invoking `mount(8)` (`csi_mounter.go:mount`).
- Holds `m.mux` across mount execution while guarding `podProfiles` separately with `m.profileMu` so `startAcceptConn` does not block behind slow mount syscalls (`csi_mounter.go:72-76`).
- Pins `.volumes` and `.volumes/<vol>` with `O_NOFOLLOW` via `util.OpenEmptyDirVolume`, then performs unlink, `fchownFunc`, bind (`/proc/self/fd/<volDirFd>/socket`), `unix.Fstatat(..., AT_SYMLINK_NOFOLLOW)` symlink/socket verification, `fchownatFunc(..., AT_SYMLINK_NOFOLLOW)`, and stale-file removal directly on the pinned directory FDs to prevent TOCTOU symlink swaps (`csi_mounter.go:createSocket`).
- Calls `ul.SetUnlinkOnClose(false)` because `procSocketPath` embeds `volDirFd`, which closes when `createSocket` returns (`csi_mounter.go:275-280`).
- Calls `m.addProfileVolume` before starting `startAcceptConn` and retains volume entries until the last listener calls `m.doneProfileVolume` (`csi_mounter.go:190-192,414-427`).
- Closes the listener and `/dev/fuse` FD when `startAcceptConn` exits or after the 1-hour `context.WithTimeout` expires; standalone sidecar restarts are not supported (`csi_mounter.go:194-206,431-466`). Note: if `mountFn()` fails before `createSocket`, `fd` is not closed on that error return (`csi_mounter.go:167-170`).

## Side Effects
- Opens `/dev/fuse` (`O_RDWR`, `0o644`) and calls `MountSensitiveWithoutSystemdWithMountFlags(..., []string{"--internal-only"})`, optionally elevating `fuseMaxPagesLimit` when supported and kernel reader is enabled (`csi_mounter.go:149-166`).
- Calls `util.ApplySysfsConfig` to apply BDI sysfs settings (`csi_mounter.go:172`).
- Changes ownership of `.volumes`, `.volumes/<vol>`, and `socket` to `webhook.NobodyUID`/`webhook.NobodyGID` (`csi_mounter.go:241-248,297-300`).
- Creates a short symlink at `util.GetSocketBasePath(podUID, volumeName, m.fuseSocketDir)` for metrics lookup (`csi_mounter.go:258-262`).
- Unlinks stale `socket`, `config.yaml`, `error`, `ready`, and `kernel-params.json` files inside the pinned volume directory (`csi_mounter.go:235,311-315`).
- On `createSocket` failure, closes `fd` and calls `m.UnmountWithForce(target, 5*time.Second)` (`csi_mounter.go:175-186`).
- Spawns two goroutines per mount: a 1-hour timeout closer and `startAcceptConn`, which sends the FD and JSON `MountConfig` via `util.SendMsg` (`csi_mounter.go:198-206,461`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/csi_mounter/...`
- Run full unit suite: `make unit-test`
