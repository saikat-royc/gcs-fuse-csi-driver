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

# pkg/csi_driver

## Overview
Core CSI driver implementation (`package driver`) serving the gRPC Identity, Controller, and Node services for `gcsfuse.csi.storage.gke.io`, plus shared-node mounter pod lifecycle, NUMA/multi-NIC source routing, HWGRO enablement, Istio DirectPath checks, and mount-option parsing.

## Interface
- Driver & server: `DefaultName` (`"gcsfuse.csi.storage.gke.io"`), `GCSDriver`, `GCSDriverConfig`, `GCSDriverFeatureOptions`, `FeatureGCSFuseProfiles`, `GoMemLimitOptions`, `SharedMountOptions`, `NewGCSDriver`, `(*GCSDriver).RecordEventf`, `(*GCSDriver).ValidateControllerServiceRequest`, `(*GCSDriver).Run` (`gcs_fuse_driver.go`); `NonBlockingGRPCServer`, `NewNonBlockingGRPCServer` (`server.go`).
- Identity & Controller RPCs: `newIdentityServer` (`GetPluginInfo`, `GetPluginCapabilities`, `Probe` in `identity.go`); `newControllerServer` (`ControllerGetCapabilities`, `ValidateVolumeCapabilities`, `ControllerPublishVolume`, `ControllerUnpublishVolume`, `CreateVolume`, `DeleteVolume`), `MinimumVolumeSizeInBytes` (`1 * util.MiB`), `ParameterKey*`, `tagKeyCreatedFor*` (`controller.go`).
- Node RPCs: `newNodeServer`, `UmountTimeout` (`5s`), `GCSFuseKernelParamsFilePollInterval` (`5s`), `FuseMountType` (`"fuse"`), `NodeGetInfo`, `NodeGetCapabilities`, `NodePublishVolume`, `NodePublishVolumeForSharedMount`, `NodeUnpublishVolume`, `NodeStageVolume`, `NodeUnstageVolume`, `minGKEVersionByMinorForTPUv6e`, `populateDriverFlagsForDefaulting` (`node.go`).
- Network: `NetworkManager`, `NewNetworkManager`, `LinkDevice`, `Route`, `Rule`, `GetDeviceForNumaNode`, `AddSourceRouteForDevice`, `(*realNetworkManager).EnableHWgroOnDefaultNIC` (`network.go`).
- Shared mount: `MounterPodSocketFile` (`"mounter.sock"`), `MounterPodManagedImageKeyword` (`"managed"`), `sharedMount`, `createMounterPodName`, `createMounterPod`, `createMounterPodSpec`, `waitForMounterPodScheduled`, `mounterPodTemplate`, `deleteMounterPod`, `waitForMounterServer`, `checkMounterPodErrorFile` (`shared_mount.go`).
- Option & error helpers: `VolumeContextKey*`, sidecar minimum version constants, `FlagFileForDefaultingPath` (`"flags-for-defaulting"`), `GCSFuseProfileFlag`, `LocalSocketAddressArg`, `PublishContextKeyMounterPod*`, `NewVolumeCapabilityAccessMode`, `NewControllerServiceCapability`, `NewNodeServiceCapability`, `ParseFlagMapFromFlagFile`, `joinMountOptions`, `parseVolumeAttributes`, `extractAndValidateBucketName`, `removeDisallowedMountOptions`, `generateDisallowedFlagsMap`, `putExitFile`, `writeDriverFlagsFile` (`utils.go`).

## Invariants
- `NewGCSDriver` requires non-empty `Name`, non-empty `Version`, and `RunController || RunNode`; mount access type only (`gcs_fuse_driver.go:NewGCSDriver`, `validateVolumeCapability`). `STAGE_UNSTAGE_VOLUME` and `PUBLISH_UNPUBLISH_VOLUME` are advertised only when `SharedMountOptions.Enabled` is true.
- Per-key locking via `volumeLocks.TryAcquire` returns `codes.Aborted` on contention (`controller.go`: volumeID / nodeID+volumeID; `node.go`: `targetPath` / `stagingPath`).
- `nodeServer` applies `rate.NewLimiter(2, 20)` only after pod lookup, request/capability validation, and `targetPath` lock acquisition (`node.go:145,453-458`).
- Bucket name validation runs before `BuildProfileConfig` (`node.go:397,1438`): in `NodePublishVolume` (`node.go:397`) it runs before pod lookup, whereas in `executeNodeStageVolume` (`node.go:1438`) it runs after `GetPodWithFallback` and `GetNode`. Dynamic mounts (`bucketName == "_"`) skip `volumeStateStore`, bucket access check, bucket location lookup, and kernel-params monitoring (`node.go:464,628,707`).
- Shared-mount publish enforces matching `ServiceAccountName` and `FSGroup` against the mounter pod (`codes.PermissionDenied`), `PodRunning` phase, no error file, healthy container status, and an existing staging mount (`node.go:221-285`). Sidecar mode requires the injected sidecar container (`codes.Internal` if `gke-gcsfuse/volumes` is true, else `codes.FailedPrecondition`) (`node.go:508-517`).
- Symlink errors in `PrepareEmptyDir`, `putExitFile`, `populateDriverFlagsForDefaulting`, `Mount`/`MountWithProfile`, and `CheckAndDeleteStaleFile` map to `codes.PermissionDenied` (`node.go:527-529,559,612,672,1525,1614`; `utils.go:symlinkOrInternalCode`).
- `joinMountOptions` makes `gid`, `file-mode`, and `dir-mode` last-write-wins, and `experimental-local-socket-address` first-write-wins (`utils.go:joinMountOptions`). `onlyDirPrefix` and `isAnonymousAccess` prefer CLI flags over config-file keys (`utils.go`).
- `appendGrpcByDefaultOptions` preserves user-set `enable-grpc-by-default`; otherwise fails closed to `false` for missing node/machine-type, unsupported TPU v6e GKE version, or `istio-init` running after `gke-gcsfuse-sidecar` without excluding port `443` and DirectPath CIDRs (`node.go:1083-1279`).
- `ControllerPublishVolume` rejects custom mounter images without `MounterPodManagedImageKeyword` unless `AllowCustomMounterImages || util.IsStrictManagedSidecarImage(image)` (`controller.go:ControllerPublishVolume`). `createMounterPodSpec` runs `Privileged: true`, `PullAlways`, `NodeSelector` pinning, and propagates only `FSGroup` (`shared_mount.go`).
- `generateDisallowedFlagsMap` returns an empty map when `gcsFuseSidecarImage == ""`. Otherwise, `allowPrivateSidecar` is `Enabled && EnableProfilesV2 && !util.IsManagedSidecarImage(image)`: `profile` is allowed only when `EnableGcsfuseProfilesInternal` (`--enable-gcsfuse-profiles-internal`, default `false`) is true and (`allowPrivateSidecar` or min version / `AssumeGoodSidecarVersion`); `file-cache-medium` is allowed when `Enabled` is true and (`allowPrivateSidecar` or min version / `AssumeGoodSidecarVersion`) (`utils.go:771-794`).
- `NetworkManager` is unsynchronized; callers must hold `Lock`/`Unlock` across read-modify-write sequences. Route table IDs stay in `[50, 252]` at rule priority `10000` (`network.go`).
- `NodeUnpublishVolume` retries unmount with exponential backoff (`7s/6` steps with `MounterForceUnmounter`, `2s/5` fallback) (`node.go:62-73,757-771,806-834`). `NodeStageVolume` calls `cleanupStagingPath` on error (`node.go:1379-1384`).
- `putExitFile` and `writeDriverFlagsFile` pin parent directories with `O_NOFOLLOW`; note `waitForMounterServer` currently checks `mounter.sock` via `os.Stat` (TODO notes symlink traversal risk vs. `os.Lstat`) (`shared_mount.go:waitForMounterServer`).
- `logGRPC` temporarily mutates `nodePublishReq.VolumeContext[VolumeContextKeyServiceAccountToken]` in place while formatting, then restores it (`utils.go:logGRPC`). `DeleteVolume` does not call `Close()` on the GCS storage service (`controller.go:DeleteVolume`).

## Side Effects
- Serves gRPC with `logGRPC` unary interceptor and calls `klog.Fatalf`/`klog.Fatal` on server parse/listen/serve failures (`server.go:serve`). Optionally starts `profiles.Scanner` goroutine (`gcs_fuse_driver.go:Run`).
- Calls Kubernetes API (Pods, PVs, PVCs, ConfigMaps, StorageClasses, Nodes, PodTemplates, Events) and GCS storage/control APIs (`CheckBucketExists`, `GetBucket`, `CreateBucket`, `DeleteBucket`, `BucketLocationType`).
- Filesystem/mounts: `os.MkdirAll`, `util.PrepareEmptyDir`, `writeDriverFlagsFile`, `putExitFile` (chowns to `NobodyUID:NobodyGID`), socket symlinks under `FuseSocketDir`, `MountSensitiveWithoutSystemd` bind mounts, `Mount`/`MountWithProfile`, `Unmount`/`UnmountWithForce`, `CleanupSocket`, `mount.CleanupMountPoint`, `util.ApplySysfsConfig`, and `util.MountUsingElevatedFuseMaxPagesLimit`.
- Host networking: reads `/sys/class/net/<name>/device/numa_node` and `/etc/iproute2/rt_tables`, appends route tables, adds IPv4 netlink rules/routes, and toggles `rx-gro-hw`/`rx-lro` via ethtool ioctl (`network.go`).
- Spawns goroutines for `util.MonitorKernelParamsFile` and `EnableHWgroOnDefaultNIC`; mutates `volumeStateStore`, registers/unregisters `MetricsManager` collectors, and dials the mounter pod over Unix-socket gRPC (`node.go`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/csi_driver/...`
- Run full unit & sanity suites: `make unit-test && make sanity-test`
