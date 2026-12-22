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

# pkg/cloud_provider/metadata

## Overview
GCE metadata service wrapper (`package metadata`) exposing the cluster project ID, Workload Identity pool, and identity provider, plus a fake implementation (`fake.go`) for tests.

## Interface
- Production (`metadata.go`): `Service` (`GetProjectID`, `GetIdentityPool`, `GetIdentityProvider`), `NewMetadataService(identityPool, identityProvider string) (Service, error)`.
- Fake (`fake.go`): `NewFakeService(projectID, location, clusterName, gkeEnv string) (Service, error)`.

## Invariants
- `NewMetadataService` defaults an empty `identityPool` to `<projectID>.svc.id.goog` (`metadata.go:48-51`).
- `NewFakeService` accepts only `gkeEnv` values in `{"prod", "staging", "staging2", "test", "sandbox"}` (`fake.go:25-50`).

## Side Effects
- `NewMetadataService` queries the GCE metadata server via `metadata.ProjectIDWithContext(context.Background())` (`metadata.go:43`).
- `NewFakeService` reads `CLOUDSDK_API_ENDPOINT_OVERRIDES_CONTAINER` when `gkeEnv == "sandbox"` (`fake.go:44`).

## Verification
- Run: `go build -mod=vendor ./pkg/cloud_provider/metadata/...` (no unit test files currently exist in this package).
