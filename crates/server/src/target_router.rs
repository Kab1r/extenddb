// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Outer X-Amz-Target-prefix router.
//!
//! Both the dynamodb and streams generated routers register POST / and so
//! can't be merged via axum::Router::merge. This router reads the
//! X-Amz-Target header and forwards to the matching inner smithy service.
//!
//! The smithy services are built with `Body = http_body_util::Full<Bytes>` (error
//! type `Infallible`). The dispatch handler buffers the axum request body into
//! `Bytes` first, then wraps it in a `Full<Bytes>` before calling the smithy
//! service via `tower::ServiceExt::oneshot`.
//!
//! `DdbService` and `StreamsService` are `Clone + Send` but not `Sync` (their
//! inner `BoxCloneService` only requires `Send`). We therefore wrap them in
//! `Arc<Mutex<_>>` to satisfy axum's state requirement of `Clone + Send + Sync`.

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use tower::{Service as _, ServiceExt as _};

use crate::service_router::{DdbService, StreamsService};

const DYNAMODB_PREFIX: &str = "DynamoDB_20120810.";
const STREAMS_PREFIX: &str = "DynamoDBStreams_20120810.";

#[derive(Clone)]
struct TargetRouterState {
    dynamodb_svc: Arc<Mutex<DdbService>>,
    streams_svc: Arc<Mutex<StreamsService>>,
}

pub fn build_target_router(dynamodb_svc: DdbService, streams_svc: StreamsService) -> Router {
    let state = TargetRouterState {
        dynamodb_svc: Arc::new(Mutex::new(dynamodb_svc)),
        streams_svc: Arc::new(Mutex::new(streams_svc)),
    };
    Router::new()
        .route("/", post(dispatch))
        .with_state(state)
}

async fn dispatch(
    State(state): State<TargetRouterState>,
    req: Request,
) -> Response {
    let target = req
        .headers()
        .get("x-amz-target")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("")
        .to_owned();

    // Buffer the body to Bytes. This is required because the smithy services
    // are built with `Body = Full<Bytes>` (not axum::body::Body) to satisfy
    // the `RequestRejection: From<B::Error>` constraint (Infallible works;
    // axum::Error does not). We collect first, then rebuild the request.
    let (parts, body) = req.into_parts();
    let bytes = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(e) => {
            tracing::warn!("failed to buffer DynamoDB request body: {e}");
            return (StatusCode::BAD_REQUEST, "failed to read request body").into_response();
        }
    };
    let full_body: Full<Bytes> = Full::new(bytes);
    let req = axum::http::Request::from_parts(parts, full_body);

    if target.starts_with(DYNAMODB_PREFIX) {
        // Clone the service so we don't hold the mutex across an await point.
        let svc = state.dynamodb_svc.lock().unwrap().clone();
        match svc.oneshot(req).await {
            Ok(resp) => resp.map(Body::new).into_response(),
            Err(e) => match e {},
        }
    } else if target.starts_with(STREAMS_PREFIX) {
        let svc = state.streams_svc.lock().unwrap().clone();
        match svc.oneshot(req).await {
            Ok(resp) => resp.map(Body::new).into_response(),
            Err(e) => match e {},
        }
    } else {
        unknown_operation(&target).into_response()
    }
}

fn unknown_operation(target: &str) -> Response {
    let body = serde_json::json!({
        "__type": "com.amazon.coral.service#UnknownOperationException",
        "message": format!("Unknown operation: {target}"),
    });
    (
        StatusCode::BAD_REQUEST,
        [("content-type", "application/x-amz-json-1.0")],
        body.to_string(),
    )
        .into_response()
}
