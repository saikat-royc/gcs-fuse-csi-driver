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

# pkg/util/goclientobjectcommands

## Overview
Minimal helper package (`package goclientobjectcommands`) providing `O_DIRECT` read-only file open and fail-fast close helpers used by GCS object upload code.

## Interface
- Constants (`file_operations.go:26-28`): `FilePermission_0400` (`0400`).
- Functions (`file_operations.go:30-44`): `OpenFileAsReadonly(filepath string) (*os.File, error)`, `CloseFile(file *os.File)`.

## Invariants
- `OpenFileAsReadonly` always opens with `os.O_RDONLY|syscall.O_DIRECT` and mode `0400` (`file_operations.go:30-37`).
- `CloseFile` terminates the process via `log.Fatalf` on any close error (inline comment: `// Todo: change to CloseFileShouldNotThrowError`) (`file_operations.go:39-44`).

## Side Effects
- Opens local files with `O_DIRECT` (subject to filesystem support and buffer-alignment constraints) and calls `log.Fatalf` on close failure.

## Verification
- Run: `go build -mod=vendor ./pkg/util/goclientobjectcommands/...` (no unit test files currently exist in this package).
