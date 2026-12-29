//! The analytics tag is on the server-rendered page only where KYOMI_ANALYTICS_KEY names a site,
//! so people who run their own copy are not tracked.
#![cfg(feature = "ssr")]

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The front page of a dashboard server started with that value of KYOMI_ANALYTICS_KEY.
async fn page(key: Option<&str>) -> String {
    let address = TcpListener::bind("127.0.0.1:0")
        .expect("free port")
        .local_addr()
        .expect("address");
    let mut command = Command::new(env!("CARGO_BIN_EXE_dashboard-server"));
    command
        .env_remove("KYOMI_ANALYTICS_KEY")
        .env("LEPTOS_OUTPUT_NAME", "dashboard")
        .env("LEPTOS_SITE_ADDR", address.to_string())
        // Nothing listens here: the page renders without the query API.
        .env("QUERY_API_URL", "http://127.0.0.1:9/graphql")
        .stderr(Stdio::null());
    if let Some(key) = key {
        command.env("KYOMI_ANALYTICS_KEY", key);
    }
    let _server = Server(command.spawn().expect("start the dashboard server"));
    let started = Instant::now();
    loop {
        match reqwest::get(format!("http://{address}/")).await {
            Ok(response) => {
                assert!(response.status().is_success(), "{}", response.status());
                return response.text().await.expect("page");
            }
            Err(error) => assert!(started.elapsed() < Duration::from_secs(60), "{error}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_set_key_puts_the_tag_on_the_page_once() {
    let page = page(Some("site-key")).await;
    let tag = r#"<script defer data-key="site-key" src="https://analytics.kyomi.ai/k.js"></script>"#;
    assert_eq!(page.matches(tag).count(), 1, "{page}");
    assert_eq!(page.matches("analytics.kyomi.ai").count(), 1);
}

#[tokio::test]
async fn without_a_key_the_page_has_no_tag() {
    for key in [None, Some("")] {
        let page = page(key).await;
        assert!(page.contains("</head>"), "{page}");
        assert!(!page.contains("analytics.kyomi.ai"), "KYOMI_ANALYTICS_KEY={key:?}");
    }
}
