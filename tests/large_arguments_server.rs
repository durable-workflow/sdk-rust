//! What a workflow hands to a child, to its next run and to another workflow
//! goes through the namespace's external storage if it is large.
use durable_workflow::{
    json, ChildWorkflowOptions, Client, CreateNamespaceOptions, NamespaceExternalStorageOptions,
    Value, Worker, WorkflowResultOptions,
};
use std::time::Duration;

fn client_in(namespace: Option<&str>) -> Client {
    let builder = Client::builder(std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap())
        .token(Some(std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap()));
    match namespace {
        Some(namespace) => builder.namespace(namespace),
        None => builder,
    }
    .build()
    .unwrap()
}

#[tokio::test]
#[ignore = "requires an isolated published Server"]
async fn published_server_passes_large_arguments_on() {
    const SIZE: usize = 3 << 20;
    let name = format!("rust-large-{}", durable_workflow::Uuid::new_v4());
    let admin = client_in(None);
    admin
        .create_namespace(&name, CreateNamespaceOptions::new())
        .await
        .unwrap();
    admin
        .set_namespace_external_storage(&name, NamespaceExternalStorageOptions::new("local"))
        .await
        .unwrap();
    let client = client_in(Some(&name));
    let mut worker = Worker::new(client.clone(), &name).poll_timeout(Duration::from_millis(100));
    worker.register_workflow("large.child", |_, args| async move {
        Ok(json!(args[0].as_str().unwrap().len()))
    });
    worker.register_workflow("large.listen", |ctx, _| async move {
        let mut got = Vec::new();
        for _ in 0..2 {
            let args = ctx.wait_signal("tell").await?;
            got.push(json!([args[0], args[1].as_str().unwrap().len()]));
        }
        Ok(Value::Array(got))
    });
    worker
        .declare_workflow_signal::<(String, String)>("large.listen", "tell")
        .unwrap();
    let queue = name.clone();
    worker.register_workflow("large.send", move |ctx, args| {
        let queue = queue.clone();
        async move {
            let (step, text) = (args[0].clone(), args[1].clone());
            if step == "first" {
                let size = ctx
                    .start_child_workflow(
                        "large.child",
                        ChildWorkflowOptions::new(&queue),
                        json!([text]),
                    )
                    .await?;
                assert_eq!(size.result, json!(SIZE));
            }
            ctx.signal_external_workflow("listen", "tell", json!([step, text]))
                .await?;
            // One more task, which replays what the run sent.
            ctx.sleep(Duration::from_secs(1)).await?;
            if step == "first" {
                return ctx.continue_as_new(json!(["next", text]));
            }
            Ok(Value::Null)
        }
    });
    let listener = client
        .start_workflow("large.listen", &name, "listen", json!([]))
        .await
        .unwrap();
    let text = "x".repeat(SIZE);
    let sender = client
        .start_workflow("large.send", &name, "send", json!(["first", text]))
        .await
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        worker
            .run_until(async {
                let _ = stopped.await;
            })
            .await
    });
    let options = WorkflowResultOptions::new().timeout(Duration::from_secs(60));
    assert_eq!(
        listener.result(options.clone()).await.unwrap(),
        json!([["first", SIZE], ["next", SIZE]])
    );
    assert_eq!(sender.result(options).await.unwrap(), Value::Null);
    let _ = stop.send(());
    running.await.unwrap().unwrap();
    admin.delete_namespace(&name).await.unwrap();
}
