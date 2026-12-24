//! Messages of a stream that wait before the workflow reads them, against an
//! isolated Server (sdk-rust#718).
use durable_workflow::{
    json,
    testing::{WorkflowEnvironment, WorkflowHistory},
    Client, Result, Value, Worker, WorkflowContext, WorkflowResultOptions,
};
use std::{collections::BTreeSet, time::Duration};

const WORKFLOW: &str = "tests.rust-waiting-messages";

fn client(url: &str, token: &str) -> Client {
    Client::builder(url)
        .token(Some(token.into()))
        .build()
        .unwrap()
}

/// Reads the messages one by one. The timer is before the first or in the
/// middle, or there is none.
async fn read(ctx: WorkflowContext, input: Value) -> Result<Value> {
    let (count, timer) = (input[0].as_u64().unwrap(), input[1].as_u64());
    let stream = ctx.message_stream("orders")?;
    let mut read = Vec::new();
    for number in 0..count {
        if timer == Some(number) {
            ctx.sleep(Duration::from_secs(2)).await?;
        }
        read.push(stream.receive_one().await?.message_id);
    }
    Ok(json!(read))
}

fn worker(client: Client, queue: &str) -> Worker {
    let mut worker = Worker::new(client, queue).poll_timeout(Duration::from_millis(500));
    worker.register_workflow(WORKFLOW, read);
    worker
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires an isolated Server"]
async fn waiting_messages_do_not_each_need_a_task() {
    let url = std::env::var("DURABLE_WORKFLOW_SERVER_URL").unwrap();
    let token = std::env::var("DURABLE_WORKFLOW_AUTH_TOKEN").unwrap();
    let client = client(&url, &token);
    // How many come before the first task, how many later one by one, where the
    // workflow sleeps, and how many tasks that takes at most.
    for (before, later, timer, most) in [
        (50, 0, None, 2),
        (50, 3, None, 5),
        (50, 0, Some(20), 3),
        (0, 50, Some(0), 52),
    ] {
        let case = format!("{before} before, {later} later, {timer:?}");
        let queue = format!("rust-stream-{}", durable_workflow::Uuid::new_v4());
        let handle = client
            .start_workflow(WORKFLOW, &queue, &queue, json!([before + later, timer]))
            .await
            .unwrap();
        let send = |number: usize| {
            let (client, id) = (client.clone(), queue.clone());
            async move {
                let message = format!("message-{number}");
                let sent = client.append_message_stream(&id, "orders", &message, json!({}));
                sent.await.unwrap();
            }
        };
        for number in 0..before {
            send(number).await;
        }
        let running = worker(client.clone(), &queue);
        let running = tokio::spawn(async move {
            running
                .run_until(tokio::time::sleep(Duration::from_secs(9)))
                .await
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        for number in before..before + later {
            send(number).await;
        }
        let read = handle
            .result(WorkflowResultOptions::default())
            .await
            .unwrap();
        let sent: Vec<_> = (0..before + later)
            .map(|number| format!("message-{number}"))
            .collect();
        assert_eq!(read, json!(sent), "{case}");
        running.await.unwrap().unwrap();

        let run = handle.run_id.as_deref().unwrap();
        let export = client.export_workflow_history(&queue, run).await.unwrap();
        let tasks: BTreeSet<_> = export["history_events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| &event["payload"]["task"])
            .filter(|task| task["type"] == "workflow")
            .filter_map(|task| task["id"].as_str())
            .collect();
        println!("{case}: {} tasks", tasks.len());
        assert!(tasks.len() <= most, "{case}: {} tasks", tasks.len());
        let offline = Client::new("http://127.0.0.1:9").unwrap();
        let replayed = WorkflowEnvironment::from_worker(worker(offline, &queue))
            .replay(&WorkflowHistory::from_export(export).unwrap())
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        assert!(replayed.completed, "{case}");
    }
}
