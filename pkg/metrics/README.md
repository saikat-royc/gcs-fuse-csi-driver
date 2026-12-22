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

# pkg/metrics

## Overview
Node-side sidecar Prometheus metrics scraper/aggregator and controller-side sync-metric server (`package metrics`), plus test fakes (`fake.go`). Scrapes each mounted volume's sidecar `metrics.sock` over a symlink-safe Unix socket dialer and normalizes metrics into either the pod-level or volume-level schema.

## Interface
- Production managers & helpers (`metrics.go`): `SocketName` (`"metrics.sock"`), `Manager`, `NewMetricsManager(metricsEndpoint, fuseSocketDir string, maximumNumberOfCollectors int, clientset clientset.Interface, streamMetrics, sequentialMetrics, enableGcsFuseVolumeMetricsSchema bool) Manager`, `MetricSchemaPolicy`, `ProcessMetricsData(io.Reader) (map[string]*dto.MetricFamily, error)`, `PrometheusMetricManager`, `NewPrometheusMetricManager(metricsEndpoint string, mux *http.ServeMux) *prometheusMetricManager`, `GetErrorCode(error) string`, `ExtractK8sController(*corev1.Pod) (string, string)`.
- HTTP & Prometheus surface (`metrics.go`): serves `/metrics`, honors `X-Prometheus-Scrape-Timeout-Seconds` and `Accept-Encoding: gzip`, requests `expfmt.TypeProtoDelim` (`q=1.0`) over `expfmt.TypeTextPlain` (`q=0.5`); exposes `sync_pv_count` and `sync_pod_count` counters with label `status_code`.
- Fakes (`fake.go`): `FakeCollectorInfo`, `FakeMetricsManager`, `NewFakeMetricsManager`, `FakePrometheusMetricManager`, `NewFakePrometheusMetricsManager`.

## Invariants
- Bounds sidecar HTTP response bodies to `maxMetricsResponseBytes` (`4 MiB`) via `limitedMetricsReader` and each delimited protobuf `MetricFamily` to `maxMetricFamilyBytes` (`2 MiB`) via `protodelim.UnmarshalOptions` (`metrics.go:101-140,850,914`).
- Serializes sequential scrapes via buffered channel `sequentialScrapeSlot` (capacity `1`); returns HTTP `503` if waiting expires while request context is still live (`metrics.go:190,263-299`).
- `sequentialMetricsBudgetFor` defaults to `30s` and lowers to `0.9 * X-Prometheus-Scrape-Timeout-Seconds` when valid and smaller (rejecting NaN/Inf/overflow). `perMountScrapeTimeout` defaults to `5s` (`metrics.go:90,97,243-259`).
- `RegisterMetricsCollector` is a no-op when `maximumNumberOfCollectors == 0`, idempotent per `mountPath` unless `podUID` or `volumeName` changed, and skips new collectors when `len >= maximumNumberOfCollectors` (`metrics.go:568-598`).
- `dialUnixSocketNoFollow` walks relative dirs under the emptyDir anchor with `O_NOFOLLOW`, opens `metrics.sock` with `O_PATH|O_NOFOLLOW|O_CLOEXEC`, verifies via `Fstat` it is `S_IFSOCK` (not `S_IFLNK`), and dials `/proc/self/fd/<fd>` (`metrics.go:700-735`).
- `resolveMetricFamilySchema` keeps gRPC metrics (`grpc_` or `volume_grpc_`) on `podSchemaPolicy` even when `enableGcsFuseVolumeMetricsSchema` is true (`metrics.go:502-504,969-983`). `transformMetricFamily` converts `GAUGE_HISTOGRAM` to `HISTOGRAM`, drops invalid/unknown metrics, removes colliding labels, adds sorted `constLabelPairs`, and clears `TimestampMs` (`metrics.go:1011-1053`).
- `scrapeMetricFamilies` selects proto vs. text strictly from response `Content-Type`; skips pods that are nil, not `PodRunning`, or terminating (`metrics.go:790-849`).
- `FakeMetricsManager` protects maps with `sync.Mutex`; `FakePrometheusMetricManager` has no mutex (`fake.go:39,105-118`).

## Side Effects
- `InitializeHTTPHandler` starts background HTTP server goroutines (`metricsEndpoint`, `ReadTimeout=10s`, `WriteTimeout=10s`, `MaxHeaderBytes=1MiB`); `prometheusMetricManager` calls `klog.Fatalf` on listen failure and registers `sync_pv_count`/`sync_pod_count` globally via `prometheus.MustRegister` (`metrics.go:473-492,1186-1220`).
- Calls `clientset.GetPod`, opens emptyDir Unix sockets via `OpenDirNoFollow`/`Openat`/`Fstat`, sends HTTP GET over `/proc/self/fd/<fd>` with `DisableKeepAlives: true`, and uses global `sync.Pool`s (`gzipPool`, `bufioReaderPool`) (`metrics.go`).
- Mutates `mm.registry`, `mm.collectors`, `mm.volumeMountPathRegistered`, and mutates `*dto.MetricFamily` fields in place during transform/text encoding (`metrics.go`).

## Verification
- Run: `go test -mod=vendor -v ./pkg/metrics/...`
- Run full unit suite: `make unit-test`
