#[allow(dead_code)]
#[path = "../examples/loopback.rs"]
mod example;
use device_runtime::*;
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn repeated_shutdown_during_reconnect() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let dir = std::env::temp_dir().join(format!("runtime-c5-{}-{port}", std::process::id()));
    let storage = Storage::open(&dir).unwrap();
    for _ in 0..2 {
        let rt = DeviceRuntime::assemble(
            Some(storage.clone()),
            "c5".into(),
            Some(Arc::new(example::Mock)),
        );
        let devices = Arc::downgrade(&rt.devices);
        let ssh = Arc::downgrade(&rt.ssh);
        example::exchange(&rt, false).await;
        set_alias_and_notify(&rt, "mock", Some("echo-test".into())).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while rt.manager.canon_key("echo-test") != "mock" {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        rt.refresh_remotes(&[ss_core::RemoteDevice {
            id: "peer".into(),
            host: "127.0.0.1".into(),
            port,
            secure_port: None,
            verify_http: false,
            tls_only: false,
            mac: None,
            nickname: None,
        }]);
        for _ in 0..2 {
            drop(
                tokio::time::timeout(Duration::from_secs(6), listener.accept())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        let mut events = rt.subscribe();
        rt.close().await.unwrap();
        assert!(matches!(
            events.recv().await.unwrap(),
            SerialEvent::PortClosed { .. }
        ));
        rt.close().await.unwrap();
        assert!(rt
            .acquire("mock".into(), Default::default(), SessionId::next())
            .await
            .is_err());
        drop(rt);
        assert!(devices.upgrade().is_none() && ssh.upgrade().is_none());
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Closed)
        ));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn shutdown_interrupts_running_script() {
    let dir = std::env::temp_dir().join(format!("runtime-script-{}", std::process::id()));
    let storage = Storage::open(&dir).unwrap();
    let rt = DeviceRuntime::new(&storage, "script");
    let mut events = rt.subscribe();
    let worker = tokio::spawn(ss_core::run_script_with_timeout(
        "mock",
        r#"log("started"); while (true) { await sleep(20); }"#,
        rt.manager.clone(),
        Some(Duration::from_secs(30)),
        Default::default(),
        "test",
        Default::default(),
        Default::default(),
        None,
        None,
        None,
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap(),
        SerialEvent::ScriptLog { .. }
    ));
    rt.close().await.unwrap();
    assert!(matches!(
        worker.await.unwrap(),
        Err(ss_core::ScriptError::Aborted)
    ));
    std::fs::remove_dir_all(dir).unwrap();
}
