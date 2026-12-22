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

# pkg/cloud_provider

## Overview
Kubernetes informer/clientset wrapper, GCP Workload Identity token exchange, GCS/Storage Control service wrapper, and GCE metadata client.

## Subdirectories & Boundaries
- [clientset](./clientset/README.md) - Memory-trimmed Kubernetes informer/clientset wrapper, `singleflight` pod fallback, and `FakeClientset`.
- [auth](./auth/README.md) - Workload Identity K8s-to-STS-to-IAM token exchange, rate-limited `AltTokenSource`, and fakes.
- [storage](./storage/README.md) - GCS and Storage Control API wrapper, error-code normalization, and in-memory fake.
- [metadata](./metadata/README.md) - GCE metadata project/pool/provider wrapper and test fake.

## Verification
- Run: `go test -mod=vendor -v ./pkg/cloud_provider/...`
- Run full unit suite: `SKIP_VAR=true make unit-test`
