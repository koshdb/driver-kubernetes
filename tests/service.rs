//! Real HTTP/1.1 requests to disposable loopback fixtures. No external services,
//! credentials, fixed ports, or TLS overrides required.
use database_domain::{ConnectionProfile, EngineKind, SessionActivity, TlsMode, Value};
use database_drivers::DatabaseSession;
use database_drivers::external_driver_process::ExternalProcessSession;
use driver_plugin_sdk::DriverManifest;
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use url::Url;

async fn fixture(engine: EngineKind) -> (ConnectionProfile, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut p = ConnectionProfile::new("fixture", engine);
    p.host = "127.0.0.1".into();
    p.port = Some(listener.local_addr().unwrap().port());
    p.tls_mode = TlsMode::Disable;
    p.query_timeout_secs = 5;
    if p.engine != EngineKind::Kubernetes {
        p.username = "test".into();
    }
    p.password = "fixture".into();
    (p, listener)
}

fn manifest(profile: &ConnectionProfile) -> DriverManifest {
    DriverManifest {
        id: profile.engine.id().into(),
        name: profile.engine.display_name().into(),
        version: env!("CARGO_PKG_VERSION").into(),
        executable: env!("CARGO_BIN_EXE_kosh-driver-kubernetes").into(),
        args: vec![],
        author: "Kosh".into(),
        description: String::new(),
        default_port: profile.engine.default_port(),
        supports_sql: false,
    }
}

async fn worker(profile: &ConnectionProfile) -> anyhow::Result<ExternalProcessSession> {
    ExternalProcessSession::connect(profile, &manifest(profile)).await
}

async fn request(socket: &mut TcpStream) -> (Url, String) {
    let mut reader = BufReader::new(socket);
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert!(reader.read_line(&mut headers).await.unwrap() > 0);
        assert!(headers.len() < 16384);
    }
    let target = headers
        .strip_prefix("GET ")
        .unwrap()
        .split_once(' ')
        .unwrap()
        .0;
    (
        Url::parse(&format!("http://localhost{target}")).unwrap(),
        headers,
    )
}

async fn reply(socket: &mut TcpStream, body: &str) {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
}

async fn expect_close(socket: &mut TcpStream) {
    let eof = timeout(Duration::from_secs(4), socket.read_u8())
        .await
        .unwrap();
    assert_eq!(eof.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
}

fn param(url: &Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

#[tokio::test]
async fn kubernetes_worker_keeps_cursor_after_idle_without_an_extra_probe() -> anyhow::Result<()> {
    let (mut p, listener) = fixture(EngineKind::Kubernetes).await;
    p.database = "demo".into();
    p.options.insert("browser_idle_secs".into(), "1".into());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let (url, _) = request(&mut socket).await;
        assert_eq!(url.path(), "/version");
        reply(&mut socket, r#"{"gitVersion":"v1.34.0"}"#).await;
        let (url, headers) = request(&mut socket).await;
        assert_eq!(url.path(), "/api/v1/namespaces/demo/pods");
        assert_eq!(param(&url, "includeObject").as_deref(), Some("None"));
        assert!(headers.contains("authorization: Bearer fixture\r\n"));
        assert!(headers.contains("accept: application/json;as=Table;g=meta.k8s.io;v=v1\r\n"));
        reply(&mut socket, r#"{"kind":"Table","metadata":{"continue":"next+/="},"columnDefinitions":[{"name":"Name","type":"string"}],"rows":[{"cells":["one"],"object":{"private":"sensitive"}}]}"#).await;
        expect_close(&mut socket).await;
        let (mut socket, _) = listener.accept().await.unwrap();
        let (url, _) = request(&mut socket).await;
        assert_eq!(url.path(), "/api/v1/namespaces/demo/pods");
        assert_eq!(param(&url, "continue").as_deref(), Some("next+/="));
        reply(&mut socket, r#"{"kind":"Table","metadata":{},"columnDefinitions":[{"name":"Name","type":"string"}],"rows":[{"cells":["two"]}]}"#).await;
        for (resource, group) in [
            ("services", "/api/v1"),
            ("deployments", "/apis/apps/v1"),
            ("statefulsets", "/apis/apps/v1"),
            ("jobs", "/apis/batch/v1"),
        ] {
            let (url, _) = request(&mut socket).await;
            assert_eq!(url.path(), format!("{group}/namespaces/demo/{resource}"));
            assert_eq!(param(&url, "continue"), None);
            reply(&mut socket, r#"{"kind":"Table","metadata":{},"columnDefinitions":[{"name":"Name","type":"string"}],"rows":null}"#).await;
        }
        expect_close(&mut socket).await;
    });
    let session = worker(&p).await?;
    assert!(
        session
            .fetch_table_page(None, "secrets", 0, 1)
            .await
            .is_err()
    );
    let first = session.fetch_table_page(None, "pods", 0, 1).await?;
    assert!(first.has_more);
    assert!(!serde_json::to_string(&first)?.contains("sensitive"));
    assert!(session.fetch_table_page(None, "jobs", 1, 1).await.is_err());
    timeout(Duration::from_secs(4), async {
        while session.activity().await != SessionActivity::Released {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await?;
    let second = session.fetch_table_page(None, "pods", 1, 1).await?;
    assert!(!second.has_more);
    assert_eq!(second.grid.get(0, 0), Some(&Value::Text("two".into())));
    for resource in ["services", "deployments", "statefulsets", "jobs"] {
        assert_eq!(
            session
                .fetch_table_page(None, resource, 0, 1)
                .await?
                .grid
                .row_count,
            0
        );
    }
    session.close().await?;
    server.await?;
    Ok(())
}

#[tokio::test]
async fn rejects_redirects_oversized_payloads_and_errors_without_disclosing_data()
-> anyhow::Result<()> {
    let engine = &EngineKind::Kubernetes;
    for (status, extra, message) in [
        (
            "302 Found",
            "Location: http://localhost/?token=private\r\n",
            "Redirect refused",
        ),
        ("403 Forbidden", "", "Access denied"),
        ("429 Too Many Requests", "", "rate limit"),
        ("200 OK", "Content-Length: 3000000\r\n", "exceeds 2 MiB"),
        ("200 OK", "", "Unexpected API response"),
    ] {
        let (p, listener) = fixture(engine.clone()).await;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            socket
                .write_all(
                    format!("HTTP/1.1 {status}\r\n{extra}Connection: close\r\n\r\nprivate")
                        .as_bytes(),
                )
                .await
                .unwrap();
        });
        let error = worker(&p)
            .await
            .err()
            .expect("Rejected response")
            .to_string();
        assert!(!error.contains("private") && !error.contains("fixture"));
        assert!(error.contains(message), "{error}");
        server.await?;
    }
    Ok(())
}

#[tokio::test]
async fn interrupt_closes_an_in_flight_request_and_prevents_a_second_login() -> anyhow::Result<()> {
    let engine = &EngineKind::Kubernetes;
    let (p, listener) = fixture(engine.clone()).await;
    let (started, receive) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        request(&mut socket).await;
        reply(
            &mut socket,
            r#"{"name":"test","mode":"NORMAL","gitVersion":"v1.34.0"}"#,
        )
        .await;
        request(&mut socket).await;
        started.send(()).unwrap();
        expect_close(&mut socket).await;
    });
    let session = kosh_driver_kubernetes::open(&p).await?;
    let tab = session.clone();
    let in_flight = tokio::spawn(async move { tab.execute(engine.sample_query(), 1).await });
    timeout(Duration::from_secs(3), receive).await??;
    assert_eq!(session.activity().await, SessionActivity::Busy);
    session.interrupt();
    assert!(timeout(Duration::from_secs(2), in_flight).await??.is_err());
    session.close().await?;
    assert_eq!(session.activity().await, SessionActivity::Unavailable);
    assert!(session.ping().await.is_err());
    server.await?;
    Ok(())
}
