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

# pkg/profiles

## Overview
Storage-profile cache recommender and controller-side bucket scanner (`package profiles`). Supports both V1 (bucket-scan driven) and V2 (zero-scan, dynamic Pod cache-budget splitting, and Anywhere Cache sync) profiles.

## Interface
- Recommender (`recommender.go`): `ProfileConfig`, `PodCacheUsage`, `BuildProfileConfigParams`, `GCSFuseCSIRecommendationLog`, `BuildProfileConfig`, `NeedsBucketLocationType`, `SetBucketLocationType`, `StatCacheEnabled`, `StatCacheOverrideBytes`, `LSSDFileCacheEnabled`, `LSSDFileCacheOverrideBytes`, `NeedsPodCacheTracking`, `SplitCacheBudgets`, `MergeSCMountOptionsOnMissingKeys`, `MergeVolumeAttributesOnRecommendedMissingKeys`, `MergeRecommendedMountOptionsOnMissingKeys`.
- Recommender constants (`recommender.go:42-84`): `fuseFileCacheMediumPriority` (V1 default `"gpu:ram|lssd,tpu:ram,general_purpose:ram|lssd"`, V2 default `""`), `fuseMemoryAllocatableFactor` (`"0.7"`), `fuseEphemeralStorageAllocatableFactor` (`"0.85"`), `metadataStatCacheBytesPerObjectHNS` (`1500`), `metadataStatCacheBytesPerObjectFlat` (`1700`), `minMetadataStatCacheMBSize` (`34`).
- Scanner (`scanner.go`): `ConfigFile`, `ConfigGlobal`, `DatafluxConfig`, `ScannerConfig`, `EventInfo`, `Scanner`, `NewScanner`, `(*Scanner).Start`, `AddPV`, `DeletePV`, `AddPod`, `DeletePod`. Registers `/healthz/leader-election` when leader election is enabled; lease `gke-gcsfuse-scanner-leader`, scheduling gate `gke-gcsfuse/bucket-scan-pending`, label `gke-gcsfuse/profile-managed=true`.
- Subdirectory: [util](./util/README.md) - Profile PV/StorageClass annotation constants, override validation, and attribute fallback helpers (`package util`).

## Invariants
- `BuildProfileConfig` returns `(nil, nil)` for ephemeral volumes, `NotFound` PV/SC, empty `StorageClassName`, or non-profile SCs (`profilesutil.IsProfile(sc) == false`); after `IsProfile` passes, errors become gRPC status errors (`recommender.go:407-530`).
- V2 `BuildProfileConfig` reads `VolumeContext[webhook.GcsfuseStorageClassNameVolumeAttribute]` before falling back to `GetPV`, skips PV annotation parsing, passes `memoryBudget=0` (never picks RAM), disables LSSD file cache for `""` or zonal buckets, skips LSSD on TPU without RAM fallback, and defers logging when auto stat cache > 0 or non-RAM LSSD file cache != 0 (`recommender.go:434-499,841-987`).
- Node type precedence: `gpu` (`nvidia.com/gpu > 0`) > `tpu` (`google.com/tpu > 0`) > `general_purpose`. Resource budget uses `min(containerLimit, nodeAllocatable)` (when `containerLimit > 0`) multiplied by the allocatable factor (`recommender.go`).
- V1 enforces a 34 MiB minimum stat cache and disables file cache for zonal buckets (`recommender.go:buildCacheRequirements`).
- `SplitCacheBudgets` clamps `volumeCount >= 1`, clones `mountOptions`, reserves fixed overrides, and removes `util.FileCacheMediumConst` when LSSD splits to `0` bytes (`recommender.go:293,343-348`).
- `MergeRecommendedMountOptionsOnMissingKeys` always emits `metadata-cache:stat-cache-max-size-mb` and `file-cache:max-size-mb` (even when `0`) to override GCSFuse `--profile` (`recommender.go:703-717`).
- `NewScanner` rejects nil config or `K8SClients`. When `EnableProfilesV2` is true, `Scanner` skips Cloud Monitoring clients, periodic PV rescanning, and PVC/PV lookups in `syncPod`, removing the scheduling gate immediately (`scanner.go:347-352,420,459,660-665,1000-1033`).
- `checkPVRelevance` requires `Driver == gcsfuse.csi.storage.gke.io`, non-empty `VolumeHandle`, non-nil `sc.Parameters`, `IsProfile(sc) == true`, and valid bucket name (`scanner.go:1676-1702`). Non-override PVs carrying scan status/count/size annotations fail with `InvalidArgument` (`scanner.go:1774-1780`; `util/util.go:57-66`).
- `syncAnywhereCache` skips zonal buckets and excludes zones whose final `-` token starts with `ai` under wildcard/empty zone lists; allows only `admit-on-first-miss` or `admit-on-second-miss` (`scanner.go:1036,1271-1347`). `syncPV` still runs Anywhere Cache sync after `bypassScanForOverride` (`scanner.go:954-960`).

## Side Effects
- `BuildProfileConfig` calls `GetPV` (skipped in V2 when `VolumeContext` has the SC name), `GetSC`, and `GetNode`; `logRecommendation` (called from `SplitCacheBudgets` and cache-recommendation paths at `recommender.go:354,833,912`) prints JSON `GCSFuseCSIRecommendationLog` directly to stdout via `fmt.Println` (bypassing `klog`) (`recommender.go:442-502,591-598`).
- `Scanner` starts an HTTP metrics server, `/healthz/leader-election`, Lease leader election (`klog.Fatalf` on lock failure; `cancel()` on lost lease), worker and (V1 only) 15s rescan goroutines (`scanner.go:456-541`).
- Patches Pods (removing `gke-gcsfuse/bucket-scan-pending`) and PVs (tracking label and `bucket-scan-*` annotations), emits PV Events, and calls GCS `Bucket.Attrs`, Dataflux object listing, Cloud Monitoring `ListTimeSeries` (V1 only), Compute zone lookups, and Storage Control `Get`/`Create`/`UpdateAnywhereCache` (`scanner.go`).
- Reads `CloudConfigPath` and `GOOGLE_APPLICATION_CREDENTIALS`; mutates `trackedPVs` under `pvMutex` and records Prometheus metrics (`scanner.go`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/profiles/...`
- Run full unit suite: `make unit-test`
