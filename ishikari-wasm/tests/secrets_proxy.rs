//! A request that carries a secret in the clear (plain http, to a loopback address) goes
//! straight there, never through the proxy the environment names, which would read it. Its own
//! test binary: it sets the process's environment.

mod common;

use common::TestDb;
use ishikari::execution::{ModuleGrants, ModuleUpload, NodeModules};
use ishikari::secrets::MemorySecrets;
use ishikari_wasm::WasmModules;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const KEY: &str = "sk_live_0123456789";

const SCRIPT: &str = r#"
export const spec = { name: "test/script", category: "test" };
export async function run({ inputs }) {
  const headers = inputs.secret ? { authorization: `Bearer ${secret("api/key")}` } : {};
  const response = await fetch(inputs.url, { headers });
  return await response.text();
}
"#;

/// A proxy that counts the connections it's given, and refuses each.
async fn proxy() -> (u16, Arc<AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let connections = Arc::new(AtomicUsize::new(0));
    let counted = connections.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            counted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request).await;
                let response = "HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\n\r\n";
                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    });
    (port, connections)
}

#[tokio::test]
async fn a_secret_in_the_clear_goes_around_the_proxy() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (proxy, connections) = proxy().await;
    let at = format!("http://127.0.0.1:{proxy}");
    // The only test in this binary: nothing else reads the environment while it's set.
    for name in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
        std::env::set_var(name, &at);
    }
    for name in ["NO_PROXY", "no_proxy", "HTTPS_PROXY", "https_proxy"] {
        std::env::remove_var(name);
    }

    let port = common::keyed(KEY).await;
    let modules = WasmModules::new(db.pool.clone()).secrets(Arc::new(
        MemorySecrets::new().with_hosts("api/key", KEY, &["127.0.0.1"]),
    ));
    modules
        .upload(ModuleUpload {
            bytes: SCRIPT.as_bytes().to_vec(),
            grants: ModuleGrants {
                secrets: vec!["api/key".into()],
                allowed_hosts: vec![format!("127.0.0.1:{port}")],
                ..ModuleGrants::default()
            },
        })
        .await
        .unwrap();
    let send = |secret: bool| {
        common::run(
            &modules,
            &db.pool,
            "test/script",
            json!({ "url": format!("http://127.0.0.1:{port}/"), "secret": secret }),
        )
    };

    assert!(send(false).await.is_err(), "the proxy refuses it");
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "a request without a secret goes through the proxy"
    );
    assert_eq!(send(true).await.unwrap(), json!("sent"));
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "the proxy saw no secret"
    );

    db.finish().await;
}
