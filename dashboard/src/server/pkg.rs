use axum::http::{header, HeaderValue};
use axum::middleware::map_response;
use axum::response::Response;
use axum::Router;
use tower_http::services::ServeDir;

/// Serves the built browser files under `/pkg`. Browsers keep a copy but
/// check it on every visit, so a release takes effect at once.
pub fn pkg_routes(pkg_dir: &str) -> Router {
    Router::new()
        .fallback_service(ServeDir::new(pkg_dir).precompressed_br().precompressed_gzip())
        .layer(map_response(check_before_reuse))
}

async fn check_before_reuse(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header, Request, StatusCode};
    use tower::ServiceExt;

    /// The file names do not change between releases, so a browser must ask
    /// before reusing its copy, or it runs old code against the new API.
    #[tokio::test]
    async fn browser_files_are_checked_before_reuse() {
        let dir = std::env::temp_dir().join(format!("pkg-cache-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("dashboard.js"), "x").unwrap();
        let routes = pkg_routes(dir.to_str().unwrap());

        let get = Request::get("/dashboard.js").body(Body::empty()).unwrap();
        let first = routes.clone().oneshot(get).await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        assert_eq!(first.headers().get(header::CACHE_CONTROL).unwrap(), "no-cache");

        let again = Request::get("/dashboard.js")
            .header(header::IF_MODIFIED_SINCE, &first.headers()[header::LAST_MODIFIED])
            .body(Body::empty())
            .unwrap();
        let second = routes.oneshot(again).await.unwrap();
        assert_eq!(second.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(second.headers().get(header::CACHE_CONTROL).unwrap(), "no-cache");
        std::fs::remove_dir_all(dir).unwrap();
    }
}
