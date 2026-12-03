# PHP and Rust workers on the shared default queue

Use one disposable Native Server and the PHP and Rust Laravel apps. The
[shared acceptance issue](https://github.com/durable-workflow/.github/issues/527)
records the PHP fixture and the exact published package and Server versions.

Create a fresh Laravel for Rust application with those Rust dependency
versions. Install the integration as the README does, with `cargo add
durable-workflow-laravel`. `app.rs` reaches the core SDK through the
integration's re-export, so the application has no direct `durable-workflow`
dependency. Copy `app.rs` into its `src/lib.rs` and keep the library target name
`app`. Put the following entry point in `src/main.rs`.

```rust
fn main() -> std::process::ExitCode {
    app::run()
}
```

Set the two apps' runtime URL and worker and client tokens for the same test
namespace. Omit the task queue in both apps. Start the PHP worker with its
fixture and start the Rust worker from the Rust application directory.

```sh
cargo run --locked -j 2 -- durable-workflow:work
```

Start the PHP workflow with its fixture's `start-php.php` and start the Rust
workflow through the Rust Laravel client. Each start uses the framework's
default queue.

```sh
cargo run --locked -j 2 -- shared-default:verify
```

Verify that the PHP workflow returns `rust` and the Rust workflow returns
`php`. Each workflow calls the other language's activity without a queue
option. Stop both workers and remove the disposable Server when finished.
