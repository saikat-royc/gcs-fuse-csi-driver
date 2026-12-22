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

# pkg

## Overview
All Go library packages implementing the Cloud Storage FUSE CSI driver, mutating webhook, sidecar mounter, profile recommender/scanner, metrics collector, cloud-provider wrappers, and low-level security/OS utilities.

## Subdirectories & Boundaries
- [csi_driver](./csi_driver/README.md) - Core CSI Identity/Controller/Node gRPC driver, shared-mount pod management, NUMA/multi-NIC networking, and mount-option helpers.
- [csi_mounter](./csi_mounter/README.md) - Linux `mount.Interface` opening `/dev/fuse`, pinning emptyDir sockets with `O_NOFOLLOW`, and handing off the FD + `MountConfig`.
- [sidecar_mounter](./sidecar_mounter/README.md) - Sidecar/shared-node mounter runtime spawning `gcsfuse`, managing status pipe/startup probes, metrics proxy, and host-network token server.
- [webhook](./webhook/README.md) - Mutating/validating admission webhook injecting sidecars, volumes, OIDC/WI config, and profile labels/gates.
- [profiles](./profiles/README.md) - Storage profile V1/V2 cache recommender, controller bucket scanner, Anywhere Cache sync, and [profiles/util](./profiles/util/README.md).
- [metrics](./metrics/README.md) - Symlink-safe sidecar Prometheus scraper/aggregator, schema mapper, and controller sync metrics server.
- [cloud_provider](./cloud_provider/README.md) - Kubernetes informer/clientset wrapper, GCP token exchange (`auth`), GCS/Storage Control (`storage`), and GCE `metadata`.
- [util](./util/README.md) - `SCM_RIGHTS` FD passing, `O_NOFOLLOW` emptyDir helpers, kernel-params monitoring, locks, validation, and [goclientobjectcommands](./util/goclientobjectcommands/README.md).

## Verification
- Run: `make unit-test`
