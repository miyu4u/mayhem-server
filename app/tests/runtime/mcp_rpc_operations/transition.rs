use super::*;

#[tokio::test]
async fn cancellation_reports_races_and_recovery() {
    let f = Fixture::new().await;
    let (sender, _) = register(&f.app, "sender", "fixture.sender").await;
    let (worker, _) = register(&f.app, "worker", "fixture.echo").await;
    let d = deadline();
    let first = request(&f, &sender, &worker, "cancel", d).await;
    let id = &first["request_id"];
    assert_eq!(
        ok(&op(
            &f,
            "worker",
            &worker,
            "rpc.report",
            id,
            Some(json!({"kind":"running"}))
        )
        .await)["status"],
        "running"
    );
    assert_eq!(
        ok(&op(&f, "sender", &sender, "rpc.cancel", id, None).await)["status"],
        "cancel_requested"
    );
    let pending = row(&f.pool, id).await;
    assert!(pending.3.is_some());
    assert!(pending.5.is_some());
    ok(&op(&f, "sender", &sender, "rpc.cancel", id, None).await);
    assert_eq!(row(&f.pool, id).await, pending);
    error(
        &op(
            &f,
            "worker",
            &worker,
            "rpc.report",
            id,
            Some(json!({"kind":"cancel_ack","not_started":true})),
        )
        .await,
        "invalid_input",
    );
    assert_eq!(row(&f.pool, id).await, pending);
    assert_eq!(
        ok(&op(
            &f,
            "worker",
            &worker,
            "rpc.report",
            id,
            Some(json!({"kind":"cancel_ack","not_started":false}))
        )
        .await)["status"],
        "cancelled"
    );
    let terminal = row(&f.pool, id).await;
    op(
        &f,
        "worker",
        &worker,
        "rpc.report",
        id,
        Some(json!({"kind":"cancel_ack","not_started":false})),
    )
    .await;
    op(&f, "sender", &sender, "rpc.cancel", id, None).await;
    assert_eq!(row(&f.pool, id).await, terminal);
    let unstarted = request(&f, &sender, &worker, "unstarted", d).await;
    let uid = &unstarted["request_id"];
    op(&f, "sender", &sender, "rpc.cancel", uid, None).await;
    error(
        &op(
            &f,
            "worker",
            &worker,
            "rpc.report",
            uid,
            Some(json!({"kind":"cancel_ack","not_started":false})),
        )
        .await,
        "invalid_input",
    );
    assert_eq!(
        ok(&op(
            &f,
            "worker",
            &worker,
            "rpc.report",
            uid,
            Some(json!({"kind":"cancel_ack","not_started":true}))
        )
        .await)["status"],
        "cancelled"
    );
    let race = request(&f, &sender, &worker, "race", d).await;
    let rid = &race["request_id"];
    let (a, b) = tokio::join!(
        op(
            &f,
            "worker",
            &worker,
            "rpc.report",
            rid,
            Some(json!({"kind":"result","result":null}))
        ),
        op(
            &f,
            "worker",
            &worker,
            "rpc.report",
            rid,
            Some(json!({"kind":"error","error":"fixture_failure"}))
        )
    );
    assert_ne!(a["isError"] == true, b["isError"] == true, "{a} {b}");
    let (winner, report) = if a["isError"] != true {
        (&a, json!({"kind":"result","result":null}))
    } else {
        (&b, json!({"kind":"error","error":"fixture_failure"}))
    };
    let stable = row(&f.pool, rid).await;
    assert!(stable.2.is_some());
    if winner["structuredContent"]["status"] == "succeeded" {
        assert_eq!(ok(winner).get("result"), Some(&Value::Null));
        assert_eq!(stable.4.as_deref(), Some("null"));
    }
    ok(&op(&f, "worker", &worker, "rpc.report", rid, Some(report)).await);
    ok(&op(&f, "sender", &sender, "rpc.cancel", rid, None).await);
    assert_eq!(row(&f.pool, rid).await, stable);
    let null_request = request(&f, &sender, &worker, "null", d).await;
    let null_id = &null_request["request_id"];
    let null_result = op(
        &f,
        "worker",
        &worker,
        "rpc.report",
        null_id,
        Some(json!({"kind":"result","result":null})),
    )
    .await;
    assert_eq!(ok(&null_result).get("result"), Some(&Value::Null));
    let null_row = row(&f.pool, null_id).await;
    assert_eq!(null_row.4.as_deref(), Some("null"));
    assert_eq!(
        ok(&op(&f, "sender", &sender, "rpc.status", null_id, None).await).get("result"),
        Some(&Value::Null)
    );
    ok(&op(&f, "sender", &sender, "rpc.cancel", null_id, None).await);
    assert_eq!(row(&f.pool, null_id).await, null_row);
    let recover = request(&f, &sender, &worker, "recover", d).await;
    let xid = &recover["request_id"];
    op(&f, "sender", &sender, "rpc.cancel", xid, None).await;
    let before = row(&f.pool, xid).await;
    assert!(before.3.is_some());
    assert!(before.4.is_none());
    assert!(before.5.is_none());
    f.broker
        .reconcile_rpc_records(RpcRecovery::Deadline, d)
        .await
        .unwrap();
    let uncertain = row(&f.pool, xid).await;
    assert_eq!(uncertain.0, "UNCERTAIN");
    assert_eq!(uncertain.3, before.3);
    assert_eq!(
        ok(&op(&f, "sender", &sender, "rpc.cancel", xid, None).await)["status"],
        "uncertain"
    );
    ok(&op(
        &f,
        "worker",
        &worker,
        "rpc.report",
        xid,
        Some(json!({"kind":"running"})),
    )
    .await);
    assert_eq!(row(&f.pool, xid).await, uncertain);
    f.broker
        .reconcile_rpc_records(RpcRecovery::Restart, d + 1)
        .await
        .unwrap();
    assert_eq!(row(&f.pool, xid).await, uncertain);
    assert_eq!(row(&f.pool, rid).await, stable);
    assert_eq!(
        ok(&op(&f, "sender", &sender, "rpc.status", xid, None).await)["request_id"],
        *xid
    );
}

#[tokio::test]
async fn resumed_worker_cannot_report_old_intake() {
    let f = Fixture::new().await;
    let (sender, _) = register(&f.app, "sender", "fixture.sender").await;
    let (old, reg) = register(&f.app, "worker", "fixture.echo").await;
    let first = request(&f, &sender, &old, "old-intake", deadline()).await;
    let id = &first["request_id"];
    let resumed = call(&f.app,"worker","sessions.register",json!({"host_kind":"omp","capabilities":["fixture.echo"],"resume_session_id":old["session_id"],"resume_secret":reg["resume_secret"]}),json!({"scope":old["scope"]})).await;
    let resumed = ok(&resumed);
    let current = json!({"scope":old["scope"],"session_id":resumed["session_id"],"incarnation":resumed["incarnation"]});
    assert_ne!(current["incarnation"], old["incarnation"]);
    let baseline = row(&f.pool, id).await;
    for ctx in [&old, &current] {
        for report in [
            json!({"kind":"running"}),
            json!({"kind":"result","result":"late"}),
        ] {
            error(
                &op(&f, "worker", ctx, "rpc.report", id, Some(report)).await,
                "stale_incarnation",
            );
        }
    }
    assert_eq!(row(&f.pool, id).await, baseline);
}
