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

# VolumeStateStore size-tracking and concurrency: acceptance criteria

Status: AC-1 through AC-6 met (verified by `pkg/util` unit and `-race` tests in `SKIP_VAR=true make unit-test` and `SKIP_VAR=true make verify`).

## Scope

Objective: ensure `VolumeStateStore` (the in-memory per-volume state map in `pkg/util` used by `pkg/csi_driver` node RPCs) maintains accurate, non-negative `Size()` counts and race-free concurrent reads and writes across key overwrites and missing-key deletes.

In scope: `VolumeStateStore` (`NewVolumeStateStore`, `Size`, `Store`, `Load`, `LoadOrStore`, `Delete`) in `pkg/util/volume_state_store_lock.go`, its dedicated unit and `-race` test file (`pkg/util/volume_state_store_lock_test.go`), a package-scoped `-race` check for `./pkg/util` wired into `Makefile` `unit-test`, and documentation updates in `pkg/util/README.md` and root `AGENTS.md` in the follow-up implementation PR.

Out of scope: exported API signature changes (including `Size() int32`), edits to callers in `pkg/csi_driver/`, changes to other packages or `vendor/`, enabling `-race` across all packages in `Makefile` `unit-test`, and fuzzing harnesses (single-threaded map semantics are covered by `AC-1` through `AC-4`, and concurrency is covered by `AC-5`). `VolumeStateStore` accepts `nil` `*VolumeState` values to match Go map semantics.

Constraints: zero new `vendor/` dependencies; map mutations and size tracking must be synchronized against transient negative counts; `SKIP_VAR=true make unit-test` must run cleanly without invoking `kubectl`, `gcloud`, or `docker`; and strict OSS hygiene (zero internal links, internal IDs, or email addresses).

Status values: **open** (planned, no passing test on main), **met** (verified by named passing test/target), **deferred** (explicitly moved out of scope).

## Criteria

| ID | Criterion | Status | Tests |
| :--- | :--- | :---: | :--- |
| AC-1 | **`Store` and `Load` (insert, overwrite, `nil`, empty key):** Inserting a new key (including `""` or a `nil` `*VolumeState`) increments `Size()` by 1 and makes `Load(k)` return `(val, true)`. Overwriting an existing key (including `nil` to non-`nil` or non-`nil` to `nil`) replaces the stored pointer and leaves `Size()` unchanged. | met | `TestVolumeStateStoreStoreAndLoad` |
| AC-2 | **`Delete` (present, missing, `nil`, idempotency):** Deleting a missing or already-deleted key is a no-op (`Size()` unchanged and never negative). Deleting a present key (including a `nil`-valued entry) removes it, decrements `Size()` by 1, and makes `Load(k)` return `(nil, false)`. | met | `TestVolumeStateStoreDelete` |
| AC-3 | **`LoadOrStore` (insert vs. existing, including `nil`):** On a missing key, inserts `state` (including `nil`), increments `Size()` by 1, and returns `(state, false)`. On an existing key (including when the stored value is `nil`), preserves the existing entry without changing `Size()` and returns `(existing, true)`. | met | `TestVolumeStateStoreLoadOrStore` |
| AC-4 | **Zero-value safety:** A zero-value `VolumeStateStore{}` and a `NewVolumeStateStore()` instance behave identically without panicking regardless of which method (`Size`, `Load`, `Store`, `LoadOrStore`, or `Delete`) is called first. | met | `TestVolumeStateStoreZeroValue` |
| AC-5 | **Package-scoped `-race` CI enforcement and non-negative `Size()`:** Concurrent `Store`, `Load`, `LoadOrStore`, `Delete`, and `Size` calls pass Go `-race`; `Size() >= 0` holds at every concurrent observation; after all concurrent goroutines finish, `Size()` equals the exact count of present keys. `SKIP_VAR=true make unit-test` executes `-race` tests for `./pkg/util` (with `-mod=vendor` and without invoking `kubectl`, `gcloud`, or `docker`) so GitHub CI and Prow guard against regressions continuously. | met | `TestVolumeStateStoreConcurrent`, `SKIP_VAR=true make unit-test` |
| AC-6 | **API compatibility, doc sync, and verify gates:** All exported signatures and `pkg/csi_driver/` callers remain unchanged; the follow-up implementation PR updates `## Invariants` and `## Verification` in `pkg/util/README.md` and the Package Verification Matrix and test commands in root `AGENTS.md`; the full repository verification suite (`hack/verify-all.sh`) and unit tests pass. | met | `SKIP_VAR=true make verify`, `SKIP_VAR=true make unit-test` |
