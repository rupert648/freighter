pub mod common;

use crate::common::utils::generate_crate_payload;
use crate::common::{MockStorageProvider, ServiceStateBuilder};
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use freighter_auth::fs_backend::{self, FsAuthProvider};
use freighter_fs_index::{self, FsIndexProvider};
use freighter_server::router;
use hyper::header::AUTHORIZATION;
use serde_json::Value;
use tower::ServiceExt;

/// A router backed by the filesystem index and auth providers in a temporary directory.
fn fs_router(dir: &tempfile::TempDir) -> Router {
    let index = FsIndexProvider::new(freighter_fs_index::Config::Path(dir.path().join("index"))).unwrap();
    let auth = FsAuthProvider::new(fs_backend::Config {
        auth_path: dir.path().join("auth"),
        auth_tokens_pepper: [7; 18],
    })
    .unwrap();
    let config = ServiceStateBuilder::default().config;

    router(config, Box::new(index), Box::new(MockStorageProvider), Box::new(auth))
}

async fn send(router: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    (status, to_bytes(response.into_body(), usize::MAX).await.unwrap().to_vec())
}

async fn get_json(router: &Router, uri: &str) -> (StatusCode, Value) {
    let (status, body) = send(router, Request::get(uri).body(Body::empty()).unwrap()).await;
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

#[tokio::test]
async fn serves_recorded_publications_in_the_crates_io_shape() {
    let dir = tempfile::tempdir().unwrap();
    let router = fs_router(&dir);

    let (_, token) = send(
        &router,
        Request::post("/api/v1/crates/account")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from("username=alice"))
            .unwrap(),
    )
    .await;
    let token = String::from_utf8(token).unwrap();
    let (status, _) = send(
        &router,
        Request::put("/api/v1/crates/new")
            .header(AUTHORIZATION, &token)
            .body(Body::from(generate_crate_payload("example-lib", "1.0.0", &[1; 100], &[])))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) = get_json(&router, "/api/v1/crates/example-lib").await;
    assert_eq!(status, StatusCode::OK);
    let version = &body["versions"][0];
    assert_eq!(version["crate"], "example-lib");
    assert_eq!(version["num"], "1.0.0");
    assert_eq!(version["yanked"], false);
    assert_eq!(version["published_by"]["id"], 1);
    assert_eq!(version["published_by"]["login"], "alice");
    assert_eq!(version["crate_size"], 100);
    assert!(version["created_at"].is_string());
    assert!(version["trustpub_data"].is_null());

    // Yanking rewrites the meta file, which must keep the publication.
    let (status, _) = send(
        &router,
        Request::delete("/api/v1/crates/example-lib/1.0.0/yank")
            .header(AUTHORIZATION, &token)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) = get_json(&router, "/api/v1/crates/example-lib/1.0.0").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["version"]["yanked"], true);
    assert_eq!(body["version"]["published_by"]["login"], "alice");

    let (status, _) = get_json(&router, "/api/v1/crates/example-lib/9.9.9").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = get_json(&router, "/api/v1/crates/missing-lib").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn reports_indexes_without_crate_metadata_as_not_implemented() {
    let state = ServiceStateBuilder::default().build_no_arc();
    let router = router(state.config, state.index, state.storage, state.auth);

    let (status, _) = get_json(&router, "/api/v1/crates/example-lib").await;

    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
}
