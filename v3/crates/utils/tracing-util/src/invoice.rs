//! Exclusive, opt-in source filter. Normal spans can carry raw queries and connector errors.
use opentelemetry::{
    Context, KeyValue,
    trace::{Span, Status},
};
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    trace::{BatchSpanProcessor, SpanData, SpanEvents, SpanLinks, SpanProcessor},
};
use std::{sync::LazyLock, time::Duration};

pub(crate) static ONLY: LazyLock<bool> =
    LazyLock::new(|| std::env::var("HOHSIANG_INVOICE_DIAGNOSTICS_ONLY").as_deref() == Ok("true"));
pub(crate) struct LocalRoot;

pub fn local_root() -> bool {
    Context::current().get::<LocalRoot>().is_some()
}

pub fn has_context(headers: &http::HeaderMap) -> bool {
    headers.keys().any(|key| {
        matches!(
            key.as_str(),
            "traceparent" | "tracestate" | "traceresponse" | "b3" | "baggage"
        ) || key.as_str().starts_with("x-b3-")
    })
}

#[derive(Debug)]
pub(crate) struct Only(pub BatchSpanProcessor);

impl SpanProcessor for Only {
    fn on_start(&self, span: &mut opentelemetry_sdk::trace::Span, cx: &Context) {
        if cx.get::<LocalRoot>().is_some() {
            span.set_attribute(KeyValue::new("invoice.local", true));
        }
    }

    fn on_end(&self, mut span: SpanData) {
        if span.instrumentation_scope.name() != crate::tracer::GLOBAL_TRACER_NAME
            || !span
                .attributes
                .contains(&KeyValue::new("invoice.local", true))
            || !span.span_context.trace_state().header().is_empty()
            || !matches!(
                span.name.as_ref(),
                "/graphql"
                    | "handle_request"
                    | "execute_query"
                    | "execute"
                    | "execute_query_field_plan"
                    | "execute_remote_join_query"
                    | "execute_ndc_query"
                    | "fetch_from_data_connector"
                    | "query_post"
                    | "send_request"
            )
        {
            return;
        }
        span.attributes.retain(|a| {
            span.name == "query_post"
                && match (a.key.as_str(), &a.value) {
                    ("http.response.status_code", opentelemetry::Value::I64(100..=599)) => true,
                    ("error.type", opentelemetry::Value::String(value)) => {
                        let mut parts = value.as_str().split('.');
                        parts.next() == Some("invoice")
                            && matches!(
                                parts.next(),
                                Some("json" | "other" | "missing" | "unknown" | "none")
                            )
                            && matches!(
                                parts.next(),
                                Some(
                                    "ok" | "transport"
                                        | "ndc_error"
                                        | "invalid_error"
                                        | "json"
                                        | "schema"
                                        | "limit"
                                        | "unknown"
                                )
                            )
                            && parts.next().is_none()
                    }
                    _ => false,
                }
        });
        span.events = SpanEvents::default();
        span.links = SpanLinks::default();
        span.status = Status::Unset;
        self.0.on_end(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }
    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }
    fn set_resource(&mut self, resource: &Resource) {
        self.0.set_resource(resource);
    }
}
