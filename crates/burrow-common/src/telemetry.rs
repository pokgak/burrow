//! Log and trace initialisation, shared by both daemons.
//!
//! Logs always go to stderr. Traces, and metrics for a daemon that records
//! any, are exported over OTLP only when an endpoint is configured: a host with nowhere to send spans should not pay to
//! build them, and a collector that is down must never stall the daemon
//! talking to it.
//!
//! An `Exec` runs across client, orchestrator, node and guest agent, so "which
//! hop was slow" is not answerable from any one process's logs.

use opentelemetry::KeyValue;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::Resource;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Keeps the exporter alive and flushes it on shutdown.
///
/// Batched spans live in memory until the exporter ships them, so dropping
/// this without shutting down loses the last batch.
pub struct Telemetry {
    service_name: &'static str,
    endpoint: Option<String>,
    provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
    meters: Option<opentelemetry_sdk::metrics::SdkMeterProvider>,
}

impl Telemetry {
    /// Exports what is recorded through the global meter to the trace
    /// collector, read every `interval`. A no-op without an endpoint, which
    /// leaves the global meter recording nothing.
    pub fn export_metrics(&mut self, interval: std::time::Duration) {
        let Some(endpoint) = self.endpoint.as_deref() else {
            return;
        };
        let exporter = match opentelemetry_otlp::MetricExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint)
            .build()
        {
            Ok(exporter) => exporter,
            Err(err) => {
                tracing::error!(endpoint, %err, "otlp metric exporter unavailable");
                return;
            }
        };
        let reader = opentelemetry_sdk::metrics::PeriodicReader::builder(exporter)
            .with_interval(interval)
            .build();
        let meters = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(reader)
            .with_resource(resource(self.service_name))
            .build();
        opentelemetry::global::set_meter_provider(meters.clone());
        tracing::info!(endpoint, ?interval, "exporting metrics over otlp");
        self.meters = Some(meters);
    }

    /// Flushes pending spans and metrics. Worth awaiting on a clean shutdown
    /// path.
    pub fn shutdown(self) {
        if let Some(provider) = self.provider
            && let Err(err) = provider.shutdown()
        {
            tracing::warn!(%err, "otlp exporter did not flush cleanly");
        }
        if let Some(meters) = self.meters
            && let Err(err) = meters.shutdown()
        {
            tracing::warn!(%err, "otlp metric exporter did not flush cleanly");
        }
    }
}

fn resource(service_name: &'static str) -> Resource {
    // `builder_empty` reads nothing from the environment, which left every span
    // from a `hostNetwork` daemon without the node it runs on: the collector
    // cannot tell those pods apart by address, so it attributes them to
    // whichever one the node's IP resolves to. `OTEL_RESOURCE_ATTRIBUTES` is
    // how a deployment names that node, and the service name stays ours rather
    // than the environment's.
    Resource::builder()
        .with_service_name(service_name)
        .with_attributes([KeyValue::new("service.version", env!("CARGO_PKG_VERSION"))])
        .build()
}

/// Installs the global subscriber.
///
/// `otlp_endpoint` is the collector's gRPC address (`http://host:4317`).
/// `None` leaves tracing entirely local.
pub fn init(service_name: &'static str, otlp_endpoint: Option<&str>) -> Telemetry {
    let filter =
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let logs = tracing_subscriber::fmt::layer();

    let Some(endpoint) = otlp_endpoint.filter(|e| !e.is_empty()) else {
        tracing_subscriber::registry()
            .with(filter)
            .with(logs)
            .init();
        return Telemetry {
            service_name,
            endpoint: None,
            provider: None,
            meters: None,
        };
    };

    // Both ends must agree on the header format before either can join a
    // trace the other started.
    opentelemetry::global::set_text_map_propagator(
        opentelemetry_sdk::propagation::TraceContextPropagator::new(),
    );
    match build_provider(service_name, endpoint) {
        Ok(provider) => {
            let tracer = provider.tracer(service_name);
            tracing_subscriber::registry()
                .with(filter)
                .with(logs)
                // Context activation off is what lets `adopt` work. On, entering
                // a span starts its OpenTelemetry context, and `set_parent` on a
                // started span fails with `AlreadyStarted`; an incoming
                // `traceparent` was therefore dropped and every node-side span
                // began a trace of its own. Off, a contextual span takes its
                // parent from the tracing tree when its context is first asked
                // for, which is after `adopt` has run.
                .with(
                    tracing_opentelemetry::layer()
                        .with_tracer(tracer)
                        .with_context_activation(false),
                )
                .init();
            tracing::info!(endpoint, service_name, "exporting traces over otlp");
            Telemetry {
                service_name,
                endpoint: Some(endpoint.to_string()),
                provider: Some(provider),
                meters: None,
            }
        }
        Err(err) => {
            // Deliberately not fatal. A collector that cannot be reached is an
            // observability problem; refusing to run sandboxes over it would
            // turn it into an availability one.
            tracing_subscriber::registry()
                .with(filter)
                .with(logs)
                .init();
            tracing::error!(endpoint, %err, "otlp exporter unavailable; traces are not being exported");
            Telemetry {
                service_name,
                endpoint: Some(endpoint.to_string()),
                provider: None,
                meters: None,
            }
        }
    }
}

fn build_provider(
    service_name: &'static str,
    endpoint: &str,
) -> Result<opentelemetry_sdk::trace::SdkTracerProvider, Box<dyn std::error::Error>> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()?;

    Ok(opentelemetry_sdk::trace::SdkTracerProvider::builder()
        // Batched, so an unreachable collector backs up in a bounded queue
        // instead of blocking whatever emitted the span.
        .with_batch_exporter(exporter)
        .with_resource(resource(service_name))
        .build())
}

/// W3C trace-context propagation across the orchestrator-to-node hop.
///
/// Without it every process starts a fresh trace, so no span on the node is
/// linked to the request that caused it.
pub mod propagation {
    use opentelemetry::propagation::{Extractor, Injector};
    use tonic::metadata::{MetadataKey, MetadataMap, MetadataValue};
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    struct MetadataInjector<'a>(&'a mut MetadataMap);

    impl Injector for MetadataInjector<'_> {
        fn set(&mut self, key: &str, value: String) {
            // A header that will not parse is dropped rather than escalated:
            // an unpropagated trace is a gap in a graph, not a failed request.
            if let (Ok(key), Ok(value)) = (
                MetadataKey::from_bytes(key.as_bytes()),
                MetadataValue::try_from(value.as_str()),
            ) {
                self.0.insert(key, value);
            }
        }
    }

    struct MetadataExtractor<'a>(&'a MetadataMap);

    impl Extractor for MetadataExtractor<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key).and_then(|value| value.to_str().ok())
        }

        fn keys(&self) -> Vec<&str> {
            self.0
                .keys()
                .filter_map(|key| match key {
                    tonic::metadata::KeyRef::Ascii(key) => Some(key.as_str()),
                    tonic::metadata::KeyRef::Binary(_) => None,
                })
                .collect()
        }
    }

    /// Writes the calling span's trace context into an outgoing request.
    pub fn inject(metadata: &mut MetadataMap) {
        let context = tracing::Span::current().context();
        opentelemetry::global::get_text_map_propagator(|propagator| {
            propagator.inject_context(&context, &mut MetadataInjector(metadata));
        });
    }

    /// Adopts an incoming request's trace context as the current span's parent.
    ///
    /// A request without one simply starts its own trace, which is what a
    /// direct call to a node should do. The calling span must still be able to
    /// take a parent: [`init`] builds its layer without context activation, so
    /// the span has not started its OpenTelemetry context yet when this runs.
    pub fn adopt(metadata: &MetadataMap) {
        use opentelemetry::trace::TraceContextExt as _;

        let parent = opentelemetry::global::get_text_map_propagator(|propagator| {
            propagator.extract(&MetadataExtractor(metadata))
        });
        // A request carrying no context extracts to an invalid one, which is
        // not a failure. Only a real parent that could not be attached is, and
        // that must not pass silently: it is the difference between a joined
        // trace and two unrelated ones.
        if parent.span().span_context().is_valid()
            && tracing::Span::current().set_parent(parent).is_err()
        {
            tracing::warn!("the incoming trace context could not be adopted");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::propagation;

    /// Keeps what a provider hands it, so a test can ask which trace a span
    /// landed in without the SDK's in-memory exporter feature.
    #[derive(Clone, Debug, Default)]
    struct Capture(Arc<Mutex<Vec<SpanData>>>);

    impl SpanExporter for Capture {
        async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
            self.0.lock().expect("poisoned").extend(batch);
            Ok(())
        }
    }

    fn process(span: &SpanData) -> String {
        span.attributes
            .iter()
            .find(|pair| pair.key.as_str() == "process")
            .map(|pair| pair.value.to_string())
            .unwrap_or_default()
    }

    /// The hop the orchestrator makes to a node, as a test can make it: one
    /// span injects into a request, a second span with no tracing parent adopts
    /// it. Both must end in one trace, the second under the first.
    #[test]
    fn adopt_joins_the_trace_that_injected_it() {
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let capture = Capture::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(capture.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("test"))
                .with_context_activation(false),
        );

        tracing::subscriber::with_default(subscriber, || {
            let mut request = tonic::metadata::MetadataMap::new();
            {
                let caller = tracing::info_span!("create_sandbox", process = "orchestrator");
                let _entered = caller.enter();
                propagation::inject(&mut request);
            }
            {
                let handler = tracing::info_span!("create_sandbox", process = "node");
                let _entered = handler.enter();
                propagation::adopt(&request);
            }
        });

        let spans = capture.0.lock().expect("poisoned");
        assert_eq!(spans.len(), 2, "one span per end of the hop");
        let caller = spans
            .iter()
            .find(|span| process(span) == "orchestrator")
            .expect("the caller's span");
        let handler = spans
            .iter()
            .find(|span| process(span) == "node")
            .expect("the node's span");
        assert_eq!(
            handler.span_context.trace_id(),
            caller.span_context.trace_id(),
            "the node's span must continue the caller's trace",
        );
        assert_eq!(
            handler.parent_span_id,
            caller.span_context.span_id(),
            "the node's span must hang under the caller's",
        );
    }

    /// The resource a daemon exports under, which decides whether a collector
    /// can name the node a `hostNetwork` pod runs on.
    #[test]
    fn resource_names_the_service_from_the_argument() {
        let resource = super::resource("burrowd");
        let attribute = |key: &str| {
            resource
                .iter()
                .find(|(name, _)| name.as_str() == key)
                .map(|(_, value)| value.to_string())
        };
        assert_eq!(attribute("service.name").as_deref(), Some("burrowd"));
        assert_eq!(
            attribute("service.version").as_deref(),
            Some(env!("CARGO_PKG_VERSION")),
        );
    }
}
