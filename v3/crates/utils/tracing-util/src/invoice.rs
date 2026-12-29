//! Opt-in source projections. Normal spans can carry raw queries and connector errors.
use opentelemetry::{
    Context, KeyValue,
    trace::{Span, SpanId, Status, TraceId},
};
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    trace::{BatchSpanProcessor, SpanData, SpanEvents, SpanLinks, SpanProcessor},
};
use std::{
    collections::HashMap,
    sync::{LazyLock, Mutex},
    time::Duration,
};

pub(crate) static ONLY: LazyLock<bool> =
    LazyLock::new(|| std::env::var("HOHSIANG_INVOICE_DIAGNOSTICS_ONLY").as_deref() == Ok("true"));
pub(crate) static METER: LazyLock<Option<String>> = LazyLock::new(|| {
    std::env::var("HOHSIANG_INVOICE_METEROID_OTLP_ENDPOINT")
        .ok()
        .filter(|url| !url.trim().is_empty() && *V1)
});
pub(crate) struct LocalRoot;

pub fn exclusive() -> bool {
    *ONLY
}

pub fn local_root() -> bool {
    Context::current().get::<LocalRoot>().is_some()
}

pub fn has_context(headers: &http::HeaderMap) -> bool {
    headers.keys().any(is_context_header)
}

fn is_context_header(key: &http::HeaderName) -> bool {
    matches!(
        key.as_str(),
        PRIVATE | "traceparent" | "tracestate" | "traceresponse" | "b3" | "baggage"
    ) || key.as_str().starts_with("x-b3-")
}

const FINAL: &str = "phone-policy-final";

pub const PRIVATE: &str = "x-ngo-invoice-diag";
static V1: LazyLock<bool> =
    LazyLock::new(|| std::env::var("HOHSIANG_INVOICE_DIAGNOSTICS_VERSION").as_deref() == Ok("v1"));

pub enum Hop<'a> {
    Ndc { invoice_join: &'a mut bool },
    SyncPlugin(&'a str),
}

fn signal(headers: &http::HeaderMap, name: &str) -> Option<http::HeaderValue> {
    if !*V1 || !local_root() || (!*ONLY && (METER.is_none() || name != "meteroid")) {
        return None;
    }
    let expected = crate::get_trace_headers();
    // Include all values of every propagator (not just the first W3C parent).
    if headers
        .keys()
        .chain(expected.keys())
        .filter(|k| is_context_header(k))
        .any(|k| !headers.get_all(k).iter().eq(expected.get_all(k).iter()))
    {
        return None;
    }
    crate::get_active_span(|span| {
        let cx = span.span_context();
        if !span.is_recording()
            || !cx.is_valid()
            || cx.is_remote()
            || !cx.is_sampled()
            || !cx.trace_state().header().is_empty()
        {
            return None;
        }
        let parent = format!("00-{}-{}-01", cx.trace_id(), cx.span_id());
        if headers.get("traceparent")?.as_bytes() != parent.as_bytes() {
            return None;
        }
        let mut value = http::HeaderValue::from_str(&format!("v1:{name}:{parent}")).ok()?;
        value.set_sensitive(true);
        Some(value)
    })
}

pub async fn send(
    client: &reqwest::Client,
    mut req: reqwest::Request,
    hop: Hop<'_>,
) -> reqwest::Result<reqwest::Response> {
    let headers = req.headers_mut();
    let forged = headers.remove(PRIVATE).is_some();
    let name = match &hop {
        Hop::Ndc { invoice_join } => (**invoice_join).then_some("meteroid"),
        Hop::SyncPlugin(name) => {
            protect_final_context(name, headers);
            (*name == FINAL).then_some("final")
        }
    };
    if !forged
        && let Some(value) = name.and_then(|name| signal(headers, name))
        && let Some(mut first) = req.try_clone()
    {
        if METER.is_some() {
            project(Vec::new());
        }
        first.headers_mut().insert(PRIVATE, value);
        return send_once(first, req).await;
    }
    if METER.is_some()
        && let Hop::Ndc { invoice_join } = hop
    {
        *invoice_join = false;
    }
    client.execute(req).await
}

// reqwest 0.12 copies custom headers even when sensitive. Let it resolve the
// first redirect, then continue from the unmarked original, never replaying hop one.
async fn send_once(
    first: reqwest::Request,
    mut next: reqwest::Request,
) -> reqwest::Result<reqwest::Response> {
    use reqwest::{Client, header, redirect::Policy};
    use std::sync::{Arc, OnceLock};
    let target = Arc::new(OnceLock::new());
    let capture = target.clone();
    let first_client = Client::builder()
        .redirect(Policy::custom(move |attempt| {
            let _ = capture.set(attempt.url().clone());
            attempt.stop()
        }))
        .build()?;
    let started = std::time::Instant::now();
    let response = first_client.execute(first).await?;
    let Some(url) = target.get() else {
        return Ok(response);
    };
    // Mirror tower-http's POST redirect and reqwest's credential/referrer rules.
    if matches!(response.status().as_u16(), 301..=303) {
        *next.method_mut() = http::Method::GET;
        *next.body_mut() = None;
        for key in [
            header::CONTENT_TYPE,
            header::CONTENT_LENGTH,
            header::CONTENT_ENCODING,
            header::TRANSFER_ENCODING,
        ] {
            next.headers_mut().remove(key);
        }
    }
    let mut previous = next.url().clone();
    if previous.host_str() != url.host_str()
        || previous.port_or_known_default() != url.port_or_known_default()
    {
        for key in [
            "authorization",
            "cookie",
            "cookie2",
            "proxy-authorization",
            "www-authenticate",
        ] {
            next.headers_mut().remove(key);
        }
    }
    if previous.scheme() != "https" || url.scheme() != "http" {
        let _ = previous.set_username("");
        let _ = previous.set_password(None);
        previous.set_fragment(None);
        if let Ok(value) = header::HeaderValue::from_str(previous.as_str()) {
            next.headers_mut().insert(header::REFERER, value);
        }
    }
    *next.url_mut() = url.clone();
    let follow = Client::builder().redirect(Policy::limited(9)).build()?;
    // Final's ten-second deadline covers the entire chain, including the response body.
    if let Some(limit) = next.timeout_mut() {
        *limit = limit.saturating_sub(started.elapsed());
    }
    follow.execute(next).await
}

pub fn protect_final_context(name: &str, headers: &mut http::HeaderMap) {
    if *ONLY && name == FINAL {
        // Plugin metadata must not replace the current span or add a competing parent.
        let keys: Vec<_> = headers
            .keys()
            .filter(|k| is_context_header(k))
            .cloned()
            .collect();
        for key in keys {
            headers.remove(key);
        }
        headers.extend(crate::get_trace_headers());
    }
}

// Keep diagnostic fields out of ordinary spans. Only the marked send and its
// query own entries, consumed synchronously by on_end even on cancellation.
type Projections = HashMap<(TraceId, SpanId), Vec<KeyValue>>;
static PENDING: LazyLock<Mutex<Projections>> = LazyLock::new(Mutex::default);

fn project(attributes: Vec<KeyValue>) {
    crate::get_active_span(|span| {
        let cx = span.span_context();
        if span.is_recording()
            && let Ok(mut pending) = PENDING.lock()
        {
            pending.insert((cx.trace_id(), cx.span_id()), attributes);
        }
    });
}

pub fn record(code: Option<u16>, kind: String) {
    let mut attrs = vec![KeyValue::new("error.type", kind)];
    if let Some(code) = code {
        attrs.push(KeyValue::new("http.response.status_code", i64::from(code)));
    }
    if METER.is_some() {
        project(attrs);
    } else {
        crate::get_active_span(|span| span.set_attributes(attrs));
    }
}

#[derive(Debug)]
pub(crate) struct Only(pub BatchSpanProcessor);

impl SpanProcessor for Only {
    fn on_start(&self, span: &mut opentelemetry_sdk::trace::Span, cx: &Context) {
        if *ONLY && cx.get::<LocalRoot>().is_some() {
            span.set_attribute(KeyValue::new("invoice.local", true));
        }
    }

    fn on_end(&self, mut span: SpanData) {
        if span.instrumentation_scope.name() != crate::tracer::GLOBAL_TRACER_NAME
            || !span.span_context.trace_state().header().is_empty()
        {
            return;
        }
        if METER.is_some() {
            if !matches!(span.name.as_ref(), "query_post" | "send_request") {
                return;
            }
            let cx = &span.span_context;
            let Some(attrs) = PENDING
                .lock()
                .ok()
                .and_then(|mut pending| pending.remove(&(cx.trace_id(), cx.span_id())))
            else {
                return;
            };
            span.attributes = attrs;
        } else if !span
            .attributes
            .contains(&KeyValue::new("invoice.local", true))
            || (span.name == "execute_sync_pre_response_plugin"
                && !span
                    .attributes
                    .contains(&KeyValue::new("plugin.name", FINAL)))
            || !matches!(
                span.name.as_ref(),
                "/graphql"
                    | "execute_sync_pre_response_plugin"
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
        if METER.is_some() {
            self.0.set_resource(
                &Resource::builder_empty()
                    .with_service_name("engine-meteroid-diagnostics")
                    .build(),
            );
        } else {
            self.0.set_resource(resource);
        }
    }
}
