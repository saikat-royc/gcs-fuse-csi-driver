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

# pkg/profiles/util

## Overview
Shared helper package (`package util`; commonly imported under aliases `profilesutil` or `putil`) providing storage-profile PV/StorageClass annotation constants, override validation, and attribute fallback helpers.

## Interface
- Constants (`util.go:33-46`): `AnnotationPrefix` (`"gke-gcsfuse"`), `AnnotationStatus` (`"gke-gcsfuse/bucket-scan-status"`), `AnnotationNumObjects` (`"gke-gcsfuse/bucket-scan-num-objects"`), `AnnotationTotalSize` (`"gke-gcsfuse/bucket-scan-total-size-bytes"`), `AnnotationLastUpdatedTime` (`"gke-gcsfuse/bucket-scan-last-updated-time"`), `AnnotationLocationType` (`"gke-gcsfuse/bucket-scan-location-type"`), `AnnotationHNSEnabled` (`"gke-gcsfuse/bucket-scan-hns-enabled"`), `LabelProfile` (`"gke-gcsfuse/profile"`), `ScanOverride` (`"override"`).
- Functions (`util.go:56-159`): `ValidateStorageProfilesOverrideStatus(pv *corev1.PersistentVolume) error`, `PvAnnotationIntersection(pv *corev1.PersistentVolume, annotations []string) []string`, `ParseNonNegativeIntegerFromString(val string) (int64, error)`, `ParseOverrideStatus(pv *v1.PersistentVolume) (int64, int64, error)`, `AttributeWithSCFallback(volumeAttributes map[string]string, sc *storagev1.StorageClass, key, defaultVal string) string`, `IsProfile(sc *storagev1.StorageClass) bool`.

## Invariants
- Non-override PVs (`pv.Annotations[AnnotationStatus] != ScanOverride`) carrying any of `AnnotationStatus`, `AnnotationNumObjects`, or `AnnotationTotalSize` fail with `codes.InvalidArgument` (`util.go:57-66`).
- `ParseOverrideStatus` requires both `AnnotationNumObjects` and `AnnotationTotalSize` to be present and parseable as non-negative base-10 `int64` values (`codes.InvalidArgument` otherwise) (`util.go:104-131`).
- `AttributeWithSCFallback` precedence is `volumeAttributes` > `sc.Parameters` > `defaultVal` (`util.go:136-147`).
- `IsProfile` returns `true` only when `sc != nil`, `sc.Labels != nil`, and `gke-gcsfuse/profile` equals `"true"` after lowercasing and trimming spaces (`util.go:151-159`).

## Side Effects
- Pure helpers with no filesystem, network, or state mutation; `AttributeWithSCFallback` logs a warning via `klog.Warningf` when falling back to `defaultVal` (`util.go:145`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/profiles/util/...`
