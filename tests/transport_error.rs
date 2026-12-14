//! `Error::Transport` carries the SDK's own `TransportError`, so the HTTP
//! client is not part of the public API (#505).

use std::error::Error as _;

use durable_workflow::{Client, Error, TransportError};

#[tokio::test]
async fn a_refused_connection_is_a_transport_error_with_its_checks() {
    // Bind and drop a listener so the port is closed.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let client = Client::new(format!("http://{address}")).unwrap();
    let error = client.health().await.unwrap_err();
    let Error::Transport(transport) = &error else {
        panic!("expected a transport error, got {error:?}");
    };
    let transport: &TransportError = transport;
    assert!(transport.is_connect(), "{transport:?}");
    assert!(!transport.is_timeout());
    assert_eq!(transport.status(), None);
    assert!(transport
        .url()
        .is_some_and(|url| url.starts_with(&format!("http://{address}/"))));
    // Each message appears once in the chain: the SDK error, the transport
    // error with the HTTP client's message, then that error's own cause.
    assert!(error.to_string().starts_with("transport error: "));
    let source = error.source().expect("transport error");
    assert_eq!(source.to_string(), transport.to_string());
    let cause = transport.source().expect("connection failure cause");
    assert_ne!(cause.to_string(), transport.to_string());
}
