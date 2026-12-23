# ObjectFS Observability Guide

> **Project:** objectfs

ObjectFS follows the telemetry architecture in [`docs/telemetry.md`](../telemetry.md): *"Emit the source data on the span; choose the metrics later."* No custom metric instruments are emitted directly by the binaries; instead, `objectfs-controller`, `objectfs-node-daemon`, and `streamserver` export OpenTelemetry spans over OTLP/HTTP, and an OpenTelemetry Collector derives call-count, latency, error, and numeric-attribute metrics from those spans.

## Wiring OTLP Export

All three daemons call `otlp.Setup` ([`pkg/scoped/otlp`](../../pkg/scoped/otlp/otlp.go)) at startup with their respective `service.name` (`objectfs-controller`, `objectfs-node-daemon`, `streamserver`). Exporting is disabled until `OTEL_EXPORTER_OTLP_ENDPOINT` (or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`) is set, and can be explicitly disabled with `OTEL_SDK_DISABLED=true`.

Add the OTLP/HTTP endpoint environment variable (port `4318`) to the `objectfs-controller`, `objectfs-node-daemon`, and `streamserver` container specs in `k8s/objectfs.yaml` and `k8s/wal.yaml`:

```yaml
env:
  - name: OTEL_EXPORTER_OTLP_ENDPOINT
    value: "http://otel-collector.monitoring.svc.cluster.local:4318"
```

Keep trace sampling at 100% into the collector (or apply tail sampling only after the `spanmetrics` and `signaltometrics` connectors) so span-derived counts and sums stay accurate.

## Sample OpenTelemetry Collector Config

The configuration below uses the `opentelemetry-collector-contrib` `spanmetrics` connector for span call counts, error counts, and duration histograms, plus `signaltometrics` to project numeric span attributes into Prometheus metrics.

```yaml
receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318

processors:
  batch: {}
  deltatocumulative: {}

connectors:
  spanmetrics:
    namespace: traces.span.metrics
    histogram: { unit: s }
    dimensions:
      - name: objectfs.volume
      - name: objectfs.verify.healthy
      - name: wal.flush.trigger
      - name: wal.stream
  signaltometrics:
    error_mode: ignore
    spans:
      - name: objectfs.gc.deleted_bytes
        conditions: ['span.name == "objectfs.controller.garbage_collect_packs"']
        attributes: [{ key: objectfs.volume }]
        sum: { value: 'Int(span.attributes["objectfs.gc.deleted_bytes"])', monotonic: true }
      - name: objectfs.gc.deleted_packs
        conditions: ['span.name == "objectfs.controller.garbage_collect_packs"']
        attributes: [{ key: objectfs.volume }]
        sum: { value: 'Int(span.attributes["objectfs.gc.deleted_packs"])', monotonic: true }
      - name: blob.gc.reclaimable_bytes
        conditions: ['span.name == "blob.GarbageCollectPacks"']
        attributes: [{ key: objectfs.volume }]
        gauge: { value: 'Int(span.attributes["blob.gc.reclaimable_bytes"])' }
      - name: blob.compact.bytes_read
        conditions: ['span.name == "blob.CompactPacks"']
        attributes: [{ key: objectfs.volume }]
        sum: { value: 'Int(span.attributes["blob.compact.bytes_read"])', monotonic: true }
      - name: blob.compact.bytes_written
        conditions: ['span.name == "blob.CompactPacks"']
        attributes: [{ key: objectfs.volume }]
        sum: { value: 'Int(span.attributes["blob.compact.bytes_written"])', monotonic: true }
      - name: objectfs.verify.issues
        conditions: ['span.name == "controller.VerifyVolume"']
        attributes: [{ key: objectfs.volume }]
        gauge: { value: 'Int(span.attributes["objectfs.verify.issues"])' }
      - name: wal.flush.bytes
        conditions: ['span.name == "wal.buffer.flush"']
        attributes: [{ key: wal.flush.trigger }]
        sum: { value: 'Int(span.attributes["wal.flush.bytes"])', monotonic: true }
      - name: wal.flush.records
        conditions: ['span.name == "wal.buffer.flush"']
        attributes: [{ key: wal.flush.trigger }]
        sum: { value: 'Int(span.attributes["wal.flush.records"])', monotonic: true }
      - name: objectfs.open.replay.records
        conditions: ['span.name == "objectfs.volume.open.replay"']
        histogram: { value: 'Double(span.attributes["objectfs.open.replay.records"])' }
      - name: objectfs.open.stream.recovered_records
        conditions: ['span.name == "objectfs.volume.open.stream"']
        histogram: { value: 'Double(span.attributes["objectfs.open.stream.recovered_records"])' }
      - name: objectfs.pack_cache_evictor.bytes
        conditions: ['span.name == "objectfs.controller.pack_cache_evictor.pass"']
        sum: { value: 'Int(span.attributes["objectfs.pack_cache_evictor.bytes"])', monotonic: true }
      - name: objectfs.pack_cache_evictor.packs
        conditions: ['span.name == "objectfs.controller.pack_cache_evictor.pass"']
        sum: { value: 'Int(span.attributes["objectfs.pack_cache_evictor.packs"])', monotonic: true }

exporters:
  prometheus:
    endpoint: 0.0.0.0:8889
  otlp/traces:
    endpoint: tempo.monitoring.svc.cluster.local:4317

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [spanmetrics, signaltometrics, otlp/traces]
    metrics:
      receivers: [spanmetrics, signaltometrics]
      processors: [deltatocumulative, batch]
      exporters: [prometheus]
```

## Dashboard Panels

Every panel below uses only span names and attributes emitted by this codebase.

| Panel | Source Span(s) | Key Attributes & Metric View |
| :--- | :--- | :--- |
| **Scheduled Snapshots** | `objectfs.controller.scheduled_snapshot` | Error rate and duration by `objectfs.volume` (`status_code="STATUS_CODE_ERROR"`). |
| **Pack GC & Reclaimed Space** | `objectfs.controller.garbage_collect_packs`, `blob.GarbageCollectPacks` | Pass errors/duration, `objectfs.gc.deleted_bytes`, `objectfs.gc.deleted_packs`, `objectfs.gc.rewritten_packs`, `objectfs.gc.live_blobs`, and `blob.gc.reclaimable_bytes` / `blob.gc.packs_scanned` by `objectfs.volume`. |
| **Pack Compaction** | `objectfs.controller.compact_packs`, `blob.CompactPacks` | Error rate/duration, `blob.compact.bytes_read`, `blob.compact.bytes_written`, `blob.compact.input_packs`, `blob.compact.blobs`, and `blob.compact.candidates` by `objectfs.volume`. |
| **Volume Verification** | `controller.VerifyVolume` | Unhealthy runs (`objectfs.verify.healthy="false"`), `objectfs.verify.issues`, and `objectfs.verify.chunks_checked` by `objectfs.volume`. |
| **WAL Flush & Stream Handshake** | `wal.buffer.flush`, `wal.client.hello` | Flush duration/error rate, `wal.flush.bytes` and `wal.flush.records` sliced by `wal.flush.trigger` (`periodic`, `size_threshold`, `retry`, `explicit`, `startup`, `shutdown`), plus `wal.client.hello` error rate by `wal.stream`. |
| **Volume Open & Replay** | `objectfs.volume.open`, `objectfs.volume.open.replay`, `objectfs.volume.open.stream` | End-to-end open latency/errors by `objectfs.volume`, `objectfs.open.replay.records`, and `objectfs.open.stream.recovered_records`. |
| **Local Pack Cache Eviction** | `objectfs.controller.pack_cache_evictor.pass` | Eviction pass rate, `objectfs.pack_cache_evictor.bytes`, and `objectfs.pack_cache_evictor.packs`. |
| **Node Re-attach & TLS Load** | `objectfs.node_daemon.reattach`, `grpcutil.tls.load` | Error counts and duration on node-daemon live restarts and startup TLS certificate loads. |
| **gRPC RPC Traffic** | Standard `otelgrpc` spans (`SPAN_KIND_SERVER` / `SPAN_KIND_CLIENT`) | Error ratio and p95/p99 latency per `span_name` on `objectfs-controller` and `objectfs-node-daemon`. |
| **Kubernetes Probes** | HTTP `/healthz` and `/readyz` (`--health-address=:8081`) | Pod readiness/restarts from `kube-state-metrics` (`kube_pod_status_ready`, `kube_pod_container_status_restarts_total`). |

## Alert Rules

The PromQL examples below assume the collector configuration above (`traces.span.metrics` namespace exported to Prometheus):

- **Scheduled snapshot failure (Warning):**
  `increase(traces_span_metrics_calls_total{span_name="objectfs.controller.scheduled_snapshot",status_code="STATUS_CODE_ERROR"}[15m]) > 0`
- **Background pack GC or compaction errors (Warning):**
  `increase(traces_span_metrics_calls_total{span_name=~"objectfs\\.controller\\.(garbage_collect_packs|compact_packs)|blob\\.(GarbageCollectPacks|CompactPacks)",status_code="STATUS_CODE_ERROR"}[30m]) > 0`
- **Volume integrity issue detected (Critical):**
  `increase(traces_span_metrics_calls_total{span_name="controller.VerifyVolume",objectfs_verify_healthy="false"}[1h]) > 0` or `objectfs_verify_issues > 0`
- **WAL flush errors or retry storm (Critical):**
  `increase(traces_span_metrics_calls_total{span_name="wal.buffer.flush",status_code="STATUS_CODE_ERROR"}[10m]) > 0` or sustained `wal_flush_trigger="retry"` / p99 `traces_span_metrics_duration_seconds_bucket{span_name="wal.buffer.flush"}` exceeding your RPO budget.
- **WAL stream handshake failures (Warning):**
  `increase(traces_span_metrics_calls_total{span_name="wal.client.hello",status_code="STATUS_CODE_ERROR"}[5m]) > 3` (indicates `streamserver` connectivity issues or lost stream leadership).
- **Volume open errors or slow replay (Warning):**
  `increase(traces_span_metrics_calls_total{span_name="objectfs.volume.open",status_code="STATUS_CODE_ERROR"}[10m]) > 0` or p99 `traces_span_metrics_duration_seconds_bucket{span_name=~"objectfs\\.volume\\.open(\\.replay)?"}` exceeding 30 s.
- **Sustained pack cache eviction pressure (Warning):**
  High rate of `objectfs_pack_cache_evictor_bytes_total` or `objectfs.controller.pack_cache_evictor.pass` calls indicating `--local-pack-cache-target-bytes` is undersized for the active working set.
- **Node-daemon re-attach or TLS load failure (Critical):**
  `increase(traces_span_metrics_calls_total{span_name=~"objectfs\\.node_daemon\\.reattach|grpcutil\\.tls\\.load",status_code="STATUS_CODE_ERROR"}[10m]) > 0`
- **gRPC RPC error rate or tail latency (Warning):**
  `sum by (span_name) (rate(traces_span_metrics_calls_total{service_name="objectfs-controller",span_kind="SPAN_KIND_SERVER",status_code="STATUS_CODE_ERROR"}[5m])) / sum by (span_name) (rate(traces_span_metrics_calls_total{service_name="objectfs-controller",span_kind="SPAN_KIND_SERVER"}[5m])) > 0.01`
- **Kubernetes `/healthz` or `/readyz` probe failures (Critical):**
  `kube_pod_status_ready{namespace="kube-objectfs-system",condition="true"} == 0` for > 2 m, or rising `kube_pod_container_status_restarts_total{namespace="kube-objectfs-system"}`.
