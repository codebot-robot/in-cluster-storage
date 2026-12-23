# Telemetry

How code in this repository emits telemetry: what goes on a span, when a metric instrument is the right tool, and how things are named. Where OpenTelemetry has official guidance this page follows it and links to it; the one rule of our own comes first.

## Emit the source data on the span; choose the metrics later

We do not decide in advance which metrics exist. An operation records what it was given and what it did as attributes of its span. Metrics are derived from spans when the data is read: a count, a sum or a distribution of any numeric attribute, sliced by any other attribute of the span.

- One place emits each number, next to the code that knows it.
- The dimensions are not fixed when the code is written. A question nobody anticipated ("refresh time by number of packs fetched", "bytes read by trigger") is answered from data that already exists.
- Deriving the metric is a read-side choice. It can be a query over stored spans, the script that reads the nightly's traces, or a collector connector: `spanmetrics` produces call counts and duration histograms from spans with chosen attributes as dimensions, and `signaltometrics` produces a sum, gauge or histogram from any numeric span attribute. Both are alpha in the collector's contrib distribution at the time of writing.

What this costs:

- A value appears only when an operation runs. Nothing is reported while the process is idle.
- It depends on the spans being kept. If traces are sampled, derived counts are wrong unless the sampling is accounted for.
- A span costs far more than incrementing a counter, so it is not for per-call use on hot paths (see below).

## Spans

- One span per operation worth timing on its own: a volume open, an index refresh, a pack upload, a start-up step. Start it with `scoped.StartSpan` and end it with `scoped.EndSpan`, which records the error.
- Our own code does not add a span per call on a hot path (a FUSE read, a record append). The gRPC stats handlers already create one span per RPC.

## Span attributes

- **What the operation was given:** the volume, the pack, the trigger. Set these when the span is created, so that samplers can see them (OpenTelemetry's recommendation).
- **What it did:** objects listed, bytes read, tables served from the cache, retries. Set these before the span ends.
- **What it observed:** a size or level measured by the operation, such as the number of entries in an index after a refresh. This is source data like any other; it does not need a separate metric to be recorded.
- If the time at which something happened inside the operation matters, record a span event instead of an attribute.
- Span attributes may identify one thing (a volume ID, a pack key, a blob hash). That is what makes a span useful for one operation, and the read side decides which attributes become dimensions.

## When a metric instrument is the right tool

Two cases, both exceptions to the rule above:

1. **A path too hot for a span per call.** Count it or record its distribution with an instrument.
2. **State that must be visible while no operation is running**, or that no operation observes.

Then pick the instrument by OpenTelemetry's procedure ("Instrument selection" in the metrics supplementary guidelines):

- Counting by recording changes: a **Counter** if the value only goes up, an **UpDownCounter** if it can go down.
- Timing or recording something whose statistics are meaningful: a **Histogram**.
- Measuring an absolute value on collection: an **asynchronous UpDownCounter** if the values are additive and can go down (sizes, levels, counts of things held: summing them across processes means something), an **asynchronous Counter** if they are additive and only go up, an **asynchronous Gauge** if they are not additive (a ratio, a temperature).

Attributes on an instrument come from small fixed sets (an operation, a result, a trigger), because every combination is a time series held in memory. No blob hashes, paths, inode numbers or stream IDs.

Instruments are created once, through helpers in `pkg/scoped`, the way spans are. No instrument exists in the code yet: `pkg/scoped/otlp` sets up the meter provider and nothing uses it. The helper is written with the first instrument.

## Names

From OpenTelemetry's semantic-convention naming rules:

- Lowercase, namespaced with dots from the component inward, words inside a component joined with underscores: `blob.refresh.packs_listed`.
- No unit in the name unless it would be ambiguous without one; the unit is set on the instrument.
- No `_total` suffix on counters. UpDownCounter names are not pluralised.
- Well-known value classes (such as a volume ID) have one key and helper in `pkg/scoped/attributes.go` (`scoped.VolumeID`) so a trace query finds every span touching the same volume across packages. Record a value of a well-known class only through its helper; add a helper in the same change when introducing a new class.
- Operation-specific attribute and span names are declared as constants beside the code that sets them.

## Log lines

A log line is an event a person reads. A number that will be summed, averaged or graphed goes on a span.

## References

- Production collector configuration, dashboards, and alert rules: [`docs/runbooks/observability.md`](runbooks/observability.md)
- OpenTelemetry signals: <https://opentelemetry.io/docs/concepts/signals/>
- Traces and span attributes: <https://opentelemetry.io/docs/concepts/signals/traces/>
- Metric instruments: <https://opentelemetry.io/docs/concepts/signals/metrics/>
- Instrument selection: <https://opentelemetry.io/docs/specs/otel/metrics/supplementary-guidelines/>
- Naming: <https://opentelemetry.io/docs/specs/semconv/general/naming/>
- `spanmetrics` connector: <https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/connector/spanmetricsconnector>
- `signaltometrics` connector: <https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/connector/signaltometricsconnector>
