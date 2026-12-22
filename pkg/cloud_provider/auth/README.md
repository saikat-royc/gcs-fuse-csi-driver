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

# pkg/cloud_provider/auth

## Overview
GCP Workload Identity token exchange library (`package auth`) converting Kubernetes Service Account tokens (projected file or TokenRequest API) into STS identity-binding tokens and optional IAM-impersonated GCP SA access tokens, plus an alternate rate-limited HTTP token source and test fakes.

## Interface
- Manager (`token_manager.go`): `VolumeContextKeyServiceAccountName`, `VolumeContextKeyPodNamespace`, `TokenManager`, `NewTokenManager(meta metadata.Service, clientset clientset.Interface) TokenManager`.
- Token sources (`token_sources.go`): `GCPTokenSource` (`(*GCPTokenSource).Token`, `(*GCPTokenSource).FetchIdentityBindingToken`), `AltTokenSource` (`(*AltTokenSource).Token`), `NewAltTokenSource(ctx context.Context, tokenURL, tokenBody string) oauth2.TokenSource`; unexported rate-limit constants `tokenURLQPS` (`0.05`) and `tokenURLBurst` (`3`).
- Fakes (`fake.go`): `NewFakeTokenManager`, `FakeGCPTokenSource` (`(*FakeGCPTokenSource).Token`).

## Invariants
- `GCPTokenSource.Token` creates a `10s` context timeout (`token_sources.go:65`), covering K8s and IAM calls. Note: `stsService.V1.Token(stsRequest).Do()` (`token_sources.go:178`) omits `.Context(ctx)` and uses `&http.Client{}` (`token_sources.go:151`, no timeout), so STS calls are not bounded by the `10s` limit.
- When `fetchTokenfromFile` is `true`, `Token` reads the projected token at `webhook.SidecarContainerSATokenVolumeMountPath + "/" + webhook.K8STokenPath` and returns the STS `identityBindingToken` directly without calling `fetchGCPSAToken` (`token_sources.go:70-76,91-93`).
- When `fetchTokenfromFile` is `false`, `fetchK8sSAToken` uses the `k8sSAToken` JSON `TokenRequestStatus` map if non-empty, else calls `CreateServiceAccountToken` (`10m` TTL) and rejects a `nil` `k8sClients` (`token_sources.go:104-146`).
- `FetchIdentityBindingToken` uses a non-empty `audience` as-is; only when `audience == ""` does it derive `identityProvider` (non-GKE) or `"identitynamespace:<pool>:<provider>"` (GKE) (`token_sources.go:157-167`). It redacts `stsRequest.SubjectToken` as `"<REDACTED>"` before formatting STS errors (`token_sources.go:150-190`).
- `fetchGCPSAToken` returns `identityBindingToken` unchanged if the Kubernetes SA lacks the `iam.gke.io/gcp-service-account` annotation (`token_sources.go:193-202`).
- `AltTokenSource` rate-limits token requests via `flowcontrol.NewTokenBucketRateLimiter(0.05, 3)` and wraps results in `oauth2.ReuseTokenSource` (`token_sources.go:47-49,243-247,277-287`).

## Side Effects
- Reads local projected SA token files via `util.FetchK8sTokenFromFile`.
- Calls Kubernetes `ServiceAccounts.CreateToken` and `ServiceAccounts.Get`, STS `V1.Token`, IAM Credentials `GenerateAccessToken` (scope `storage.ScopeFullControl`), GCE `google.ComputeTokenSource`, and HTTP POST to `tokenURL`.

## Verification
- Run: `go build -mod=vendor ./pkg/cloud_provider/auth/...` (no unit test files currently exist in this package).
