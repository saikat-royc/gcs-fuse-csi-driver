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

# cmd

## Overview
Entry points for the four runtime binaries built by `Makefile` (`driver`, `sidecar-mounter`, `webhook`, `metadata-prefetch`). None of these four directories currently have unit test files.

## Subdirectories & Boundaries
- `cmd/csi_driver/main.go` (build: `make driver`):
  - Key flags: `--endpoint` (`unix:/tmp/csi.sock`), `--nodeid`, `--controller`, `--node`, `--kubeconfig-path`, `--cloud-config`, `--fuse-socket-dir` (`/sockets`), `--http-endpoint` / deprecated `--metrics-endpoint`, `--wi-node-label-check` (`true`), `--enable-hw-gro` (`true`), `--enable-gcsfuse-profiles`, `--enable-gcsfuse-profiles-v2`, `--enable-gcsfuse-kernel-params`, `--enable-grpc-by-default`, `--leader-election`, `--driver-namespace` (`gcs-fuse-csi-driver`), `--enable-profiling` (pprof on `localhost:6060`).
  - Invariants: setting both `--metrics-endpoint` and `--http-endpoint` is fatal; `--node` requires `--nodeid` and is mutually exclusive with `--controller` only in the lister/mounter/scanner setup branch (`cmd/csi_driver/main.go:279-326`), while both `RunNode` and `RunController` are still passed to `NewGCSDriver` (`gcs_fuse_driver.go:140-165`); `SharedMountOptions.Enabled` and `AllowCustomMounterImages` are hardcoded `false`; controller configures PVC lister only when V1 profiles are enabled (`profiles && !profiles-v2`); first `SIGINT`/`SIGTERM` cancels context, second calls `os.Exit(1)`.
- `cmd/sidecar_mounter/main.go` (build: `make sidecar-mounter`):
  - Key flags: `--gcsfuse-path` (`/gcsfuse`), `--volume-base-path` (`/gcsfuse-tmp/.volumes`), `--startup-probe` (`false`), `--kubeconfig-path`, `--storage-service-check-retry-*`; env `NATIVE_SIDECAR`.
  - Invariants: exits immediately after `CheckStartupProbe` when `--startup-probe` is true; sleeps `1500ms` between launching volume mounts after the first; polls `<volumeBasePath>/exit` every `5s` in non-native mode (removes on detection), or cancels context only on `SIGTERM` in native mode; waits on `mounter.WaitGroup` before exit. Calls `SetupTokenAndStorageManager` (fatal on error) and globs `<volumeBasePath>/*/socket`.
- `cmd/webhook/main.go` (build: `make webhook`):
  - Key flags: `--port` (`443`), `--health-probe-bind-address` (`:8080`), `--cert-dir` (`/etc/tls-certs`), `--sidecar-image`, `--metadata-sidecar-image`, `--sidecar-*` resource flags, `--enable-gcsfuse-profiles`, `--enable-gcsfuse-profiles-v2`, `--should-inject-sa-vol`.
  - Routes: `/inject` (admission webhook via `SidecarInjector`), `/readyz` (always returns `nil`). Syncs informers (`30m` resync) before starting; uses `ContentTypeProtobuf`; logs a warning if `kubernetes.NewForConfig` fails (leaving `client` nil so `client.DiscoveryClient.ServerVersion()` panics at line 129), logs a warning if `ServerVersion` fails, and logs `klog.Errorf` if `AddReadyzCheck` fails (line 172). Sets `EnableGcsfuseProfiles` on `metadataPrefetchSideCarConfig` but not `EnableGcsfuseProfilesV2` or `ShouldInjectSAVolume`.
- `cmd/metadata_prefetch/main.go` (build: `make metadata-prefetch`):
  - Flags: `klog` flags only. Runs `ls -R /volumes/` once (`Stdout=nil`) then blocks on `select{}` until `SIGTERM` exits `0`.

## Verification
- Build all binaries: `make all`
- Individual builds: `make driver`, `make sidecar-mounter`, `make webhook`, `make metadata-prefetch`
