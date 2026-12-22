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

# pkg/cloud_provider/storage

## Overview
Cloud Storage and Storage Control API wrapper (`package storage`) supporting bucket lifecycle, IAM policy updates, bucket access/location checks via `GetStorageLayout`, object upload/download, error-code normalization, and an in-memory fake (`fake.go`).

## Interface
- Types & interfaces (`storage.go`): `ServiceBucket`, `Service`, `ServiceManager`.
- Functions (`storage.go`): `NewGCSServiceManager() (ServiceManager, error)`, `CompareBuckets(a, b *ServiceBucket) error`, `IsNotExistErr(err error) bool`, `ParseErrCode(err error) codes.Code`.
- Fake (`fake.go`): `NewFakeServiceManager() ServiceManager`.

## Invariants
- `SetupService` rejects a `nil` `TokenSource` and polls `ts.Token()` every `5s` up to `30s` before constructing clients (`storage.go:91-106`).
- `SetupStorageServiceForSidecar` uses Application Default Credentials when `ts == nil` to avoid unnecessary STS quota usage (`storage.go:473-484`).
- `SetupStorageControlService` skips auth when `withoutAuth == true`, else uses `oauth2.ReuseTokenSource(nil, ts)` or ADC with no token polling loop (`storage.go:507-523`). It leaves `storageClient` `nil`, so only `CheckBucketExists`, `BucketLocationType`, and `Close` are safe; calling bucket/object/IAM methods dereferences `nil`.
- `CreateBucket` with `EnableZB == true` requires a 3-part zone `Location`, derives the 2-part region for `BucketAttrs.Location`, sets `CustomPlacementConfig.DataLocations`, forces `UniformBucketLevelAccess` and `HierarchicalNamespace`, and sets `StorageClass: "RAPID"` (`storage.go:163-181`).
- `DeleteBucket` returns `nil` on `IsNotExistErr` and deletes every object in the bucket before deleting the bucket (`storage.go:195-229`).
- `ParseErrCode` preserves gRPC codes from `status.FromError`; otherwise maps `IsNotExistErr` -> `codes.NotFound`, `"googleapi: Error 403"` -> `codes.PermissionDenied`, canceled/deadline -> `codes.Aborted`, and default -> `codes.Internal` (`storage.go:366-382`).
- `UploadGCSObject` assigns deferred `w.Close()` error to a local unnamed `err` (discarding the close error), and checks `if err != nil` before `OpenFileAsReadonly` while `err` is always `nil` there (`storage.go:404-417`). On any error after the deferred close is registered (`storage.go:404`; open or copy failure), deferred `w.Close()` still finalizes the writer and can commit an empty or partial object in GCS.

## Side Effects
- Opens and closes GCS HTTP/gRPC and Storage Control clients; calls GCS bucket/object/IAM APIs and Storage Control `GetStorageLayout`.
- `UploadGCSObject` opens local files via `goclientobjectcommands.OpenFileAsReadonly` (`O_DIRECT`) and closes via `defer goclientobjectcommands.CloseFile` (calls `log.Fatalf` on close error).
- `DownloadGCSObject` creates parent directories (`os.MkdirAll`, `0755`) and overwrites destination files (`os.Create`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/cloud_provider/storage/...`
