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

# proto

## Overview
Protobuf definitions and generated Go gRPC stubs for the shared-node mounter service (`proto/mounter/`).

## Subdirectories & Boundaries
- `proto/mounter/`: Contains `mounter.proto` (17 lines, `package mounter`, `go_package = "github.com/googlecloudplatform/gcs-fuse-csi-driver/proto/mounter"`), `mounter.pb.go` (183 lines), and `mounter_grpc.pb.go` (121 lines).
  - Service `Mounter`: single RPC `Mount(MountRequest) returns (MountResponse)`.
  - `MountRequest`: `string mount_point = 1`, `string volume_id = 2`, `repeated string mount_options = 3`.
  - `MountResponse`: empty message.
  - Server implemented by `pkg/sidecar_mounter/mounter_server.go` (`MounterServer`); client called by `pkg/csi_driver/node.go` (`mountToNode`) over a Unix domain socket.

## Verification
- Verify compilation via `make all` and `make unit-test`.
