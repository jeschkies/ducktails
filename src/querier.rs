//! Loki's querier, as a worker on its query-scheduler.
//!
//! A querier in this topology serves nothing: it dials the scheduler, registers
//! on a long-running bidirectional stream, and is handed one query at a time.
//! The answer goes to the *frontend* named in each request, not back to the
//! scheduler that queued it.
//!
//! What arrives is a serialised HTTP request — `frontend.encoding` defaults to
//! `json`, and only the protobuf setting sends Loki's own query types — so the
//! work here is unwrapping it, handing it to the same router `serve` exposes,
//! and wrapping the answer up again. The router is a `tower::Service`, so it
//! needs no socket to be called.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderName, HeaderValue, Request};
use datafusion::error::{DataFusionError, Result};
use tokio::sync::{Mutex, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};
use tower::ServiceExt as _;

use crate::server::{Api, router};

/// The generated clients, in one parent module: a cross-package reference in
/// the protocol — `schedulerpb` carrying an `httpgrpc.HTTPRequest` — is
/// generated as `super::httpgrpc`, so the three have to be siblings.
mod proto {
    pub mod httpgrpc {
        tonic::include_proto!("httpgrpc");
    }
    pub mod schedulerpb {
        tonic::include_proto!("schedulerpb");
    }
    pub mod frontendv2pb {
        tonic::include_proto!("frontendv2pb");
    }
}

use proto::frontendv2pb::QueryResultRequest;
use proto::frontendv2pb::frontend_for_querier_client::FrontendForQuerierClient;
use proto::httpgrpc::{Header, HttpRequest, HttpResponse};
use proto::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient;
use proto::schedulerpb::{NotifyQuerierShutdownRequest, QuerierToScheduler};

/// How long to wait before dialling the scheduler again, doubling to a ceiling.
/// Loki's own worker backs off the same way, so a restarting scheduler does not
/// get hammered.
const BACKOFF_MIN: Duration = Duration::from_millis(500);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

pub struct Worker {
    /// `host:port` of the query-scheduler.
    pub scheduler: String,
    /// How many queries to run at once — one stream each, since the scheduler
    /// hands a stream one query at a time and waits for it to finish.
    pub concurrency: usize,
    /// How the scheduler names this querier in its logs and its queue.
    pub querier_id: String,
}

/// Runs until the process ends.
pub async fn run(worker: Worker, api: Arc<Api>) -> Result<()> {
    let router = router(api);
    let frontends = Arc::new(Frontends::default());

    eprintln!(
        "ducktails: querying for scheduler {} as {} ({} concurrent)",
        worker.scheduler, worker.querier_id, worker.concurrency
    );

    let endpoint = endpoint(&worker.scheduler)?;
    let mut tasks = Vec::new();
    for _ in 0..worker.concurrency.max(1) {
        let (endpoint, router, frontends, querier_id) = (
            endpoint.clone(),
            router.clone(),
            Arc::clone(&frontends),
            worker.querier_id.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let mut backoff = BACKOFF_MIN;
            loop {
                match stream(&endpoint, &router, &frontends, &querier_id).await {
                    // The stream ended cleanly — the scheduler is shutting down
                    // or rebalancing, so reconnect without complaint.
                    Ok(()) => backoff = BACKOFF_MIN,
                    Err(e) => {
                        eprintln!("ducktails: scheduler stream: {e}");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(BACKOFF_MAX);
                        continue;
                    }
                }
            }
        }));
    }

    // The scheduler keeps a querier in its queue until the stream breaks, so
    // telling it we are going is the difference between a restart being
    // invisible and a few queries waiting out a timeout.
    terminated().await;
    eprintln!("ducktails: leaving the scheduler");
    if let Err(e) = notify_shutdown(&worker.scheduler, &worker.querier_id).await {
        eprintln!("ducktails: {e}");
    }

    for task in tasks {
        task.abort();
    }
    Ok(())
}

/// Resolves when the process is asked to stop: SIGTERM from a container
/// runtime, or Ctrl-C from a terminal.
async fn terminated() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(term) => term,
                // Without the signal handler the worker still runs; it just stops
                // less politely.
                Err(e) => {
                    eprintln!("ducktails: watching for SIGTERM: {e}");
                    let _ = interrupt.await;
                    return;
                }
            };
        tokio::select! {
            _ = interrupt => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = interrupt.await;
}

/// One registration, then queries until the stream breaks.
async fn stream(
    endpoint: &Endpoint,
    router: &Router,
    frontends: &Frontends,
    querier_id: &str,
) -> Result<()> {
    let mut scheduler = SchedulerForQuerierClient::new(endpoint.connect().await.map_err(dial)?);

    // The querier speaks first: the ID registers it, and every message after
    // that means "the last query is done, send another".
    let (ready, requests) = mpsc::channel(1);
    ready
        .send(QuerierToScheduler {
            querier_id: querier_id.to_string(),
        })
        .await
        .map_err(|_| internal("the scheduler stream closed before it opened"))?;

    let mut queries = scheduler
        .querier_loop(ReceiverStream::new(requests))
        .await
        .map_err(|e| internal(format!("opening the querier loop: {e}")))?
        .into_inner();

    while let Some(query) = queries
        .message()
        .await
        .map_err(|e| internal(format!("reading from the scheduler: {e}")))?
    {
        // Loki runs each query on its own task purely so it can keep reading the
        // stream and cancel on disconnect; the scheduler still sends one query
        // per stream at a time. Running it inline is the same lock-step without
        // the cancellation, which is a gap: a query whose frontend has gone away
        // runs to completion before anyone notices.
        let response = execute(router, query.http_request).await;

        if let Err(e) = reply(frontends, &query.frontend_address, query.query_id, response).await {
            // The frontend gave up, or went away. The query is lost either way,
            // and the scheduler has more work.
            eprintln!(
                "ducktails: answering frontend {}: {e}",
                query.frontend_address
            );
        }

        ready
            .send(QuerierToScheduler::default())
            .await
            .map_err(|_| internal("the scheduler stream closed"))?;
    }

    Ok(())
}

/// Runs one request through the HTTP router and collects the answer.
///
/// The router is a `tower::Service`, so this is the same code path a request
/// over the wire takes — the same routes, the same parameter parsing and the
/// same error mapping — with no socket in between.
async fn execute(router: &Router, request: Option<HttpRequest>) -> HttpResponse {
    let Some(request) = request else {
        // A protobuf-encoded query: `frontend.encoding=protobuf`, which this
        // querier does not implement. Saying so is better than answering the
        // wrong question.
        return status(
            501,
            "ducktails: this querier speaks frontend.encoding=json only",
        );
    };

    let mut builder = Request::builder().method(request.method.as_str()).uri(
        // Loki sends a path and query string, which is what a router wants.
        request.url.as_str(),
    );
    for header in &request.headers {
        for value in &header.values {
            if let (Ok(name), Ok(value)) = (
                HeaderName::try_from(header.key.as_str()),
                HeaderValue::try_from(value.as_str()),
            ) {
                builder = builder.header(name, value);
            }
        }
    }

    let http = match builder.body(Body::from(request.body)) {
        Ok(http) => http,
        Err(e) => return status(400, format!("ducktails: {e}")),
    };

    let response = match router.clone().oneshot(http).await {
        Ok(response) => response,
        Err(e) => return status(500, format!("ducktails: {e}")),
    };

    let (parts, body) = response.into_parts();
    let body = match axum::body::to_bytes(body, usize::MAX).await {
        Ok(body) => body.to_vec(),
        Err(e) => return status(500, format!("ducktails: reading the answer: {e}")),
    };

    HttpResponse {
        code: parts.status.as_u16() as i32,
        headers: parts
            .headers
            .iter()
            .map(|(name, value)| Header {
                key: name.as_str().to_string(),
                values: vec![String::from_utf8_lossy(value.as_bytes()).into_owned()],
            })
            .collect(),
        body,
    }
}

/// A plain-text answer, which is what Loki's own errors look like on the wire.
fn status(code: i32, message: impl Into<String>) -> HttpResponse {
    HttpResponse {
        code,
        headers: vec![Header {
            key: "Content-Type".to_string(),
            values: vec!["text/plain; charset=utf-8".to_string()],
        }],
        body: message.into().into_bytes(),
    }
}

/// The frontends answered so far, one connection each.
///
/// A query names its own frontend, and a cluster has a handful of them, so the
/// connections are worth keeping: dialling per answer would add a handshake to
/// every query.
#[derive(Default)]
struct Frontends(Mutex<HashMap<String, Channel>>);

impl Frontends {
    async fn get(&self, address: &str) -> Result<Channel> {
        let mut frontends = self.0.lock().await;
        if let Some(channel) = frontends.get(address) {
            return Ok(channel.clone());
        }

        let channel = endpoint(address)?.connect().await.map_err(dial)?;
        frontends.insert(address.to_string(), channel.clone());
        Ok(channel)
    }
}

async fn reply(
    frontends: &Frontends,
    address: &str,
    query_id: u64,
    response: HttpResponse,
) -> Result<()> {
    let channel = frontends.get(address).await?;
    FrontendForQuerierClient::new(channel)
        .query_result(QueryResultRequest {
            query_id,
            http_response: Some(response),
        })
        .await
        .map_err(|e| internal(format!("{e}")))?;
    Ok(())
}

/// Loki passes addresses as `host:port`, with the scheme implied.
fn endpoint(address: &str) -> Result<Endpoint> {
    Endpoint::from_shared(format!("http://{address}"))
        .map(|endpoint| endpoint.tcp_nodelay(true))
        .map_err(|e| DataFusionError::Plan(format!("address {address:?}: {e}")))
}

fn dial(e: tonic::transport::Error) -> DataFusionError {
    internal(format!("dialling: {e}"))
}

fn internal(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(message.into())
}

/// Tells the scheduler to stop handing out work, so a restart does not strand
/// queries in a queue waiting for a querier that has gone.
pub async fn notify_shutdown(scheduler: &str, querier_id: &str) -> Result<()> {
    let channel = endpoint(scheduler)?.connect().await.map_err(dial)?;
    SchedulerForQuerierClient::new(channel)
        .notify_querier_shutdown(NotifyQuerierShutdownRequest {
            querier_id: querier_id.to_string(),
        })
        .await
        .map_err(|e| internal(format!("notifying the scheduler of shutdown: {e}")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use datafusion::execution::context::SessionContext;
    use tempfile::tempdir;

    use crate::catalog::Catalog;

    use super::*;

    /// One logfmt line, far enough in the past to sit inside any window.
    fn api() -> (tempfile::TempDir, Arc<Api>) {
        let dir = tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("app.log"),
            "2026-11-27T10:00:00Z level=error msg=boom\n",
        )
        .expect("write");

        let pattern = dir.path().join("*.log").to_string_lossy().into_owned();
        let ctx = SessionContext::new();
        let api = Api::new(ctx, Catalog::files(&pattern));
        (dir, Arc::new(api))
    }

    fn get(url: &str) -> HttpRequest {
        HttpRequest {
            method: "GET".to_string(),
            url: url.to_string(),
            headers: vec![Header {
                key: "X-Scope-OrgID".to_string(),
                values: vec!["fake".to_string()],
            }],
            body: Vec::new(),
        }
    }

    /// The whole adapter: a serialised HTTP request in, Loki's JSON out, with no
    /// socket anywhere. The `X-Scope-OrgID` header rides along as Loki sends it.
    #[tokio::test]
    async fn a_scheduler_request_is_answered_as_loki_json() {
        let (_dir, api) = api();
        let router = router(api);

        let response = execute(
            &router,
            Some(get(
                "/loki/api/v1/query_range?query=%7B%7D&start=2026-11-27T09:00:00Z\
                 &end=2026-11-27T11:00:00Z&limit=10",
            )),
        )
        .await;

        assert_eq!(
            response.code,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let body: serde_json::Value =
            serde_json::from_slice(&response.body).expect("the answer is JSON");
        assert_eq!(body["status"], "success");
        assert_eq!(body["data"]["resultType"], "streams");
        assert_eq!(
            body["data"]["result"][0]["values"][0][1],
            "2026-11-27T10:00:00Z level=error msg=boom"
        );
        assert!(
            response
                .headers
                .iter()
                .any(|header| header.key.eq_ignore_ascii_case("content-type")),
            "the frontend reads the content type to pick a decoder"
        );
    }

    /// A query the router cannot answer keeps its status: the frontend shows the
    /// user a 400, not a 500.
    #[tokio::test]
    async fn a_bad_query_keeps_its_status() {
        let (_dir, api) = api();
        let router = router(api);

        let response = execute(&router, Some(get("/loki/api/v1/query_range?query=%7B"))).await;
        assert_eq!(
            response.code,
            400,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
    }

    /// `frontend.encoding=protobuf` sends Loki's own query types, which arrive
    /// here as an absent `httpRequest`. Answering 501 is the honest reply.
    #[tokio::test]
    async fn a_protobuf_query_is_not_implemented() {
        let (_dir, api) = api();
        let router = router(api);

        let response = execute(&router, None).await;
        assert_eq!(response.code, 501);
        assert!(
            String::from_utf8_lossy(&response.body).contains("frontend.encoding=json"),
            "the message should say what to configure"
        );
    }
}
