# Connect to a Server

[`Client::builder`](crate::Client::builder) takes the Server's address without
`/api`. The SDK doesn't read environment variables itself. The
[names that all SDKs share](https://durable-workflow.com/docs/polyglot/sdk-environment)
are the ones to use in your program.

A request may take 60 seconds, including the whole answer. Change that with
[`ClientBuilder::timeout`](crate::ClientBuilder::timeout). An answer may be 128 MiB
after decompression; change that with
[`ClientBuilder::max_response_bytes`](crate::ClientBuilder::max_response_bytes).

## A private certificate authority

The SDK trusts Mozilla's public roots. It doesn't read the operating system's trust
store or `SSL_CERT_FILE`. If your Server's certificate comes from a private
authority, add its root:

```rust,no_run
use durable_workflow::Client;
# fn client() -> Result<Client, Box<dyn std::error::Error>> {
let client = Client::builder("https://workflow.internal")
    .additional_root_certificates_pem(std::fs::read("company-ca.pem")?)?
    .build()?;
# Ok(client)
# }
```

Call it again for more roots. The public ones stay trusted. The certificate must
still be valid for the host name. Client certificates (mTLS) aren't supported.

## Requests that have no method

[`Client::control_plane_request`](crate::Client::control_plane_request) and
[`Client::worker_plane_request`](crate::Client::worker_plane_request) reach every
route of the Server with the client's token, namespace and settings:

```rust,no_run
use durable_workflow::{Client, RawRequest};
# async fn list(client: &Client) -> Result<(), durable_workflow::Error> {
let response = client
    .control_plane_request(
        RawRequest::get(["workflows", "order/42", "runs"]).query("page_size", "50"),
    )
    .await?;
if let Some(refusal) = response.refusal() {
    eprintln!("refused: {:?}", refusal.reason);
}
let body = response.error_for_status()?.json()?;
# let _ = body;
# Ok(())
# }
```

The SDK encodes each part of the path. It sends the request once and returns every
status as an answer, not as an error.
