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

# pkg/webhook

## Overview
Kubernetes mutating and validating admission webhook (`package webhook`) that injects `gke-gcsfuse-sidecar` and optional `gke-gcsfuse-metadata-prefetch` containers (native init sidecar or regular container), wires temporary/buffer/cache/token volumes, validates shared-mount and OIDC constraints, and applies profile Pod/PV mutations.

## Interface
- Admission handler & types (`mutatingwebhook.go`): `SidecarInjector`, `(*SidecarInjector).Handle` (handles `Eviction`, `PersistentVolume`, and `Pod`), `ModifyPodSpecForGCSFuseProfiles`, `(*SidecarInjector).IsGCSFuseProfilesEnabled`, `VolumeExists`, `VolumeMountExists`, `CredentialConfig`, `ValidateFSGroup`, `ValidateServiceAccountName`.
- Pod annotations (`mutatingwebhook.go:49-65`): `gke-gcsfuse/volumes`, `gke-gcsfuse/enable-native-sidecar`, `gke-gcsfuse/workload-identity-credential-configmap`, `gke-gcsfuse/enable-numa-pinning`, `gke-gcsfuse/additional-volume-mounts`, resource limit/request annotations under `gke-gcsfuse/`, and `GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES`.
- Sidecar specs & constants (`sidecar_spec.go`): `GcsFuseSidecarName` (`"gke-gcsfuse-sidecar"`), `MetadataPrefetchSidecarName`, `NobodyUID`/`NobodyGID` (`65534`), `SidecarStartupProbeMinVersion`, `SharedMount*`, `GcsfuseProfilesManagedLabel`, `GcsfuseCacheCreatedByUserLabel`, `BucketScanPendingSchedulingGate`, `GcsfuseStorageClassNameVolumeAttribute`, `GetNativeSidecarContainerSpec`, `GetSidecarStartupProbe`, `GetSidecarContainerSpec`, `GetSecurityContext`, `GetMetadataPrefetchSidecarContainerSpec`, `GetSATokenVolume`, `GetSidecarContainerVolumeSpec`, `ValidatePodHasSidecarContainerInjected`.
- Config, injection, client, parsers, volumes: `Config`, `LoadConfig`, `FakeConfig`, `FakePrefetchConfig`, `LogPodMutation` (`config.go`); `IstioSidecarName`, `injectAsNativeSidecar`, `supportsNativeSidecar`, `injectSidecarContainer` (`injection.go`); `IsPreprovisionCSIVolume`, `GetPreprovisionCSIVolume`, `GetPV`, `GetPVC`, `GetVolumesStorageClass`, `GetPodTemplate` (`client.go`); `ParseBool`, `ExtractImageAndDeleteContainer`, `parseImageName` (`parsers.go`); `isGcsFuseCSIVolume` (`volumes.go`).

## Invariants
- Denies `Eviction` requests for Pods prefixed with `util.MounterPodNamePrefix` (`mutatingwebhook.go:90-94`). Mutates/validates `PersistentVolume` and `Pod` only on `admissionv1.Create` (`mutatingwebhook.go:104-106,174-176`).
- Under Profiles V2, syncs `VolumeAttributes["gke-gcsfuse/storage-class-name"]` to `pv.Spec.StorageClassName` (or deletes it when empty) and skips `gke-gcsfuse/bucket-scan-pending` scheduling gate injection (`mutatingwebhook.go:138-152,477-538`).
- Rejects Pods mixing shared node mounts and standard mounts (`mutatingwebhook.go:246-248`). For shared-mount PVCs with an existing `PodTemplate`, requires exact `fsGroup` and `serviceAccountName` match (empty normalized to `"default"`) (`mutatingwebhook.go:200-239,735-767`).
- `gke-gcsfuse/volumes` accepts only exact `"True"`, `"true"`, `"False"`, or `"false"` (`parsers.go:ParseBool`). Rejects file-based OIDC workload identity (`CredentialSource.Executable == nil`) on `hostNetwork: true` Pods (`mutatingwebhook.go:309-315`).
- Workload identity credential ConfigMap must contain exactly 1 non-empty JSON data entry; projected WI token uses audience `"https:<audience>"`, `ExpirationSeconds: 3600`, `DefaultMode: 420` (`mutatingwebhook.go:69-70,633-639,693-712`).
- `gke-gcsfuse/additional-volume-mounts` requires `volName:mountPath` pairs with absolute paths and existing `pod.Spec.Volumes` entries; mounted `ReadOnly: true` (`mutatingwebhook.go:335-370`).
- `GetSecurityContext` enforces Restricted PSS (`AllowPrivilegeEscalation: false`, `ReadOnlyRootFilesystem: true`, drop `ALL`, `RuntimeDefault` seccomp, `RunAsNonRoot: true`, UID/GID `65534`). `EnableNumaPinning` switches seccomp to `Unconfined` and adds `CAP_SYS_NICE` (`sidecar_spec.go:225-245`).
- `GetSidecarStartupProbe` runs `/gcs-fuse-csi-driver-sidecar-mounter --startup-probe` with a 1-hour budget (`InitialDelaySeconds: 3`, `PeriodSeconds: 2`, `TimeoutSeconds: 5`, `FailureThreshold: 1800`) (`sidecar_spec.go:163-175`).
- `supportsNativeSidecar` returns `false` below Kubernetes `1.29.0`, skips per-node checks at `>= 1.35.0`, and otherwise verifies every node's `KubeletVersion >= 1.29.0` (`injection.go:67-106`).
- `getConfigFromAnnotation` copies only `ShouldInjectSAVolume`, `ContainerImage`, `ImagePullPolicy`, and `EnableGcsfuseProfiles` from `defaultConfig` before unmarshaling prefixed annotations (`config.go:146-168`). `LoadConfig` calls `resource.MustParse` on all six resource quantities (`config.go:58-63`).
- `ValidatePodHasSidecarContainerInjected` checks both `Containers` and `InitContainers` for UID/GID `65534`, `TmpVolumeMount`, and a backing `EmptyDir` volume (`sidecar_spec.go:382-460`).
- `ExtractImageAndDeleteContainer` mutates `pod.Spec.Containers`/`InitContainers` even if `parseImageName` subsequently returns an error (`parsers.go:66-85`).

## Side Effects
- Emits JSON Patch admission responses mutating `PersistentVolume` labels/attributes and `Pod` containers, init containers, volumes, labels, scheduling gates, and env vars (`mutatingwebhook.go`).
- Reads Kubernetes informer caches (`PvLister`, `PvcLister`, `ScLister`, `PodTemplateLister`, `NodeLister`), calls live `ConfigMaps.Get` with `context.Background()` for WI credential ConfigMaps (`mutatingwebhook.go:687-688`), and queries GCE metadata `ProjectIDWithContext` for `hostNetwork` Pods (`mutatingwebhook.go:381-388`).
- Mutates passed `*corev1.Pod`, `*corev1.Container.VolumeMounts`, and resource quantity pointers in place (`config.go`, `injection.go`, `parsers.go`, `sidecar_spec.go`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/webhook/...`
- Run full unit suite: `make unit-test`
