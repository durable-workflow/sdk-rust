# Positional activity interoperability

This fixture exercises the PHP and Rust managed workers against one disposable
Native Server. Each workflow calls two activities in the other SDK. One takes a
string and an integer as separate arguments. The other takes one list argument.
The fixture checks the exact results from both callers.

Set `DURABLE_WORKFLOW_RUNTIME_URL` to the test runtime, set
`DURABLE_WORKFLOW_TASK_QUEUE` to a new queue, and export the test worker and
control tokens as `DURABLE_WORKFLOW_WORKER_TOKEN` and
`DURABLE_WORKFLOW_CLIENT_TOKEN`. Copy `composer.json` into a separate PHP consumer directory and run
`composer install --no-plugins --no-scripts` there. Start the Rust worker from
the SDK checkout.

```sh
cargo run --locked -j 2 --example polyglot_positional_worker
```

```sh
php scripts/acceptance/polyglot-positional/run.php /path/to/php-consumer/vendor/autoload.php worker
```

Run the verification in a separate terminal.

```sh
php scripts/acceptance/polyglot-positional/run.php /path/to/php-consumer/vendor/autoload.php verify
```

Stop both workers when the run finishes and remove the disposable Server.
