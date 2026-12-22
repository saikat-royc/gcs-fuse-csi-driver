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

# pkg/cloud_provider/clientset

## Overview
Memory-trimmed Kubernetes informer/clientset wrapper (`package clientset`) for node and controller modes, plus a mutex-guarded `FakeClientset` test double (`fake.go`).

## Interface
- Constants & types (`clientset.go`): `PodNameIndex` (`"podName"`), `GkeMetaDataServerKey`, `MachineTypeKey`, `GkeAppliedNodeLabelsAnnotationKey`, `Interface`, `PodInfo`, `Clientset`.
- Constructors & helpers (`clientset.go`): `New(kubeconfigPath string, informerResyncDurationSec int, runController bool, kubeAPIBurst int, kubeAPIQPS float64, enableGCSFuseProfiles, enableSharedMount bool) (Interface, error)`, `K8sClient() kubernetes.Interface`, `PodNameIndexFunc`, `Configure{Pod,Node,PV,PVC,SC,PodTemplate,ConfigMap}Lister`, `GetPod`, `GetPodWithFallback`, `GetMounterPod`, `GetMounterPodsByName`, `GetNode`, `GetPV`, `GetPVC`, `GetSC`, `GetPodTemplate`, `GetConfigMap`, `CreateServiceAccountToken`, `GetGCPServiceAccountName`.
- Fakes (`fake.go`): `FakeNodeConfig`, `FakePodConfig`, `FakePVConfig`, `FakePVCConfig`, `FakeSCConfig`, `FakePodTemplateConfig`, `FakeConfigMapConfig`, `FakeClientset`, `NewFakeClientset`.

## Invariants
- `New` forces `runtime.ContentTypeProtobuf` and falls back to `rest.DefaultQPS` / `rest.DefaultBurst` when `<= 0` (`clientset.go:423-434`).
- Informer transforms strip `managedFields` and trim unused fields; node-mode `ConfigurePVLister` filters server-side by `gke-gcsfuse/profile-managed=true` so `GetPV` cannot return non-profile PVs on nodes (`clientset.go:254-260,737-749`).
- `ConfigureSCLister` filters server-side by `gke-gcsfuse/profile=true` (`clientset.go:336-338`); `ConfigureConfigMapLister` filters by `metadata.name=<SidecarImageConfigMapName>` (`clientset.go:397-399`).
- `GetPodWithFallback` coalesces node-mode `NotFound` cache misses via `singleflight.Group` with a `5s` timeout (`ResourceVersion: "0"` first, then quorum GET), trims with `trimPodObject`, and returns `DeepCopy()` (`clientset.go:659-714`).
- All `Get*` methods return an error if their corresponding lister or informer is `nil`.
- `FakeClientset` protects maps with `sync.RWMutex`, mutates `fakePod`/`fakeNode` `Name` (and `Namespace`) in place on `GetPod`/`GetNode`, and falls back to key `""` for missing PV/PVC/SC/PodTemplate/ConfigMap (`fake.go:346-452`).

## Side Effects
- Loads kubeconfig or in-cluster config, starts `SharedInformerFactory` goroutines tied to `ctx.Done()`, and blocks on `WaitForCacheSync`.
- Calls `klog.Fatalf` if `AddIndexers` fails in `configureControllerPodLister` (`clientset.go:506-508`).
- Issues Kubernetes API calls for `Pods.Get` (fallback only), `ServiceAccounts.CreateToken`, and `ServiceAccounts.Get` (`iam.gke.io/gcp-service-account`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/cloud_provider/clientset/...`
