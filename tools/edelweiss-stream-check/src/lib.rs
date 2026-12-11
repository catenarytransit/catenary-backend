//! Compile and exercise production pagination and WebSocket transport without
//! OSR graphs, PostgreSQL, or the monolithic GTFS-import dependencies.
#[path = "../../../src/edelweiss/pagination.rs"]
pub mod pagination;
#[path = "../../../src/edelweiss/websocket.rs"]
pub mod websocket;

#[cfg(test)]
mod transport_tests {
    use super::*;
    use actix_web::{App, HttpServer, web};
    use actix_web_actors::ws;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    macro_rules! receive {
        ($socket:expr) => {{
            let frame = actix_web::rt::time::timeout(Duration::from_secs(3), $socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            match frame {
                ws::Frame::Text(bytes) => serde_json::from_slice::<Value>(&bytes).unwrap(),
                other => panic!("expected JSON text, got {other:?}"),
            }
        }};
    }

    #[actix_web::test]
    async fn live_socket_streams_before_completion_correlates_ids_and_cancels() {
        let released = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let worker_release = released.clone();
        let worker_calls = calls.clone();
        let runner: Arc<websocket::Runner> = Arc::new(move |_, _, cancelled, observer| {
            worker_calls.fetch_add(1, Ordering::Relaxed);
            observer(json!({"itineraries":[{"id":"first"}]}))?;
            let end = Instant::now() + Duration::from_secs(3);
            while !worker_release.load(Ordering::Relaxed) && !cancelled.load(Ordering::Relaxed) {
                anyhow::ensure!(Instant::now() < end, "test worker timed out");
                std::thread::sleep(Duration::from_millis(1));
            }
            Ok(json!({"itineraries":[{"id":"first"},{"id":"second"}]}))
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = HttpServer::new(move || {
            App::new().app_data(web::Data::new(runner.clone())).route(
                "/ws",
                web::get().to(
                    |request, payload, runner: web::Data<Arc<websocket::Runner>>| async move {
                        websocket::start(request, payload, runner.get_ref().clone())
                    },
                ),
            )
        })
        .workers(1)
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        let (_, mut socket) = awc::Client::new()
            .ws(format!("http://{address}/ws"))
            .connect()
            .await
            .unwrap();
        let route = json!({"type":"route","requestId":"q1","query":{"from":"a"}});
        socket
            .send(ws::Message::Text(route.to_string().into()))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["type"], "accepted");
        let snapshot = receive!(socket);
        assert_eq!(snapshot["type"], "snapshot");
        assert_eq!(snapshot["requestId"], "q1");
        assert_eq!(snapshot["sequence"], 1);
        assert!(!released.load(Ordering::Relaxed)); // arrived while worker is still searching
        socket
            .send(ws::Message::Text(route.to_string().into()))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["duplicate"], true);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        socket
            .send(ws::Message::Text(
                json!({"type":"route","requestId":"q1","query":{"from":"b"}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["type"], "error");
        socket
            .send(ws::Message::Text(
                json!({"type":"cancel","requestId":"q1"}).to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["type"], "cancelling");
        assert_eq!(receive!(socket)["type"], "cancelled");
        released.store(true, Ordering::Relaxed);
        socket
            .send(ws::Message::Text(
                json!({"type":"route","requestId":"q2","query":{"from":"a"}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["requestId"], "q2");
        assert_eq!(receive!(socket)["type"], "snapshot");
        let complete = receive!(socket);
        assert_eq!(complete["type"], "complete");
        assert_eq!(complete["requestId"], "q2");
        assert_eq!(
            complete["response"]["itineraries"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        // A scroll/new query can replace a still-running request. It starts
        // only after the old worker exits, keeping one RAPTOR state per socket.
        released.store(false, Ordering::Relaxed);
        socket
            .send(ws::Message::Text(
                json!({"type":"route","requestId":"q3","query":{}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["type"], "accepted");
        assert_eq!(receive!(socket)["type"], "snapshot");
        socket
            .send(ws::Message::Text(
                json!({"type":"route","requestId":"q4","query":{"page":2}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["type"], "queued");
        let cancelled = receive!(socket);
        assert_eq!(cancelled["type"], "cancelled");
        assert_eq!(cancelled["requestId"], "q3");
        assert_eq!(receive!(socket)["requestId"], "q4");
        assert_eq!(receive!(socket)["type"], "snapshot");
        released.store(true, Ordering::Relaxed);
        assert_eq!(receive!(socket)["type"], "complete");
        // Completed identities cannot be reused for a different page/query.
        socket
            .send(ws::Message::Text(
                json!({"type":"route","requestId":"q1","query":{}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["type"], "error");
        drop(socket);
        handle.stop(true).await;
    }

    #[actix_web::test]
    async fn disconnect_releases_active_worker() {
        let stopped = Arc::new(AtomicBool::new(false));
        let worker_stopped = stopped.clone();
        let runner: Arc<websocket::Runner> = Arc::new(move |_, _, cancelled, observer| {
            observer(json!({"itineraries":[]}))?;
            let end = Instant::now() + Duration::from_secs(3);
            while !cancelled.load(Ordering::Relaxed) {
                anyhow::ensure!(Instant::now() < end, "disconnect did not cancel search");
                std::thread::sleep(Duration::from_millis(1));
            }
            worker_stopped.store(true, Ordering::Relaxed);
            Ok(json!({}))
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = HttpServer::new(move || {
            App::new().app_data(web::Data::new(runner.clone())).route(
                "/ws",
                web::get().to(
                    |request, payload, runner: web::Data<Arc<websocket::Runner>>| async move {
                        websocket::start(request, payload, runner.get_ref().clone())
                    },
                ),
            )
        })
        .workers(1)
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        let (_, mut socket) = awc::Client::new()
            .ws(format!("http://{address}/ws"))
            .connect()
            .await
            .unwrap();
        socket
            .send(ws::Message::Text(
                json!({"type":"route","requestId":"q","query":{}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        assert_eq!(receive!(socket)["type"], "accepted");
        assert_eq!(receive!(socket)["type"], "snapshot");
        drop(socket);
        actix_web::rt::time::timeout(Duration::from_secs(3), async {
            while !stopped.load(Ordering::Relaxed) {
                actix_web::rt::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        handle.stop(true).await;
    }

    #[actix_web::test]
    async fn negotiated_multiplex_overlaps_pages_and_replaces_rapid_edits() {
        use std::sync::Mutex;
        let released = Arc::new(Mutex::new(std::collections::HashSet::<String>::new()));
        let calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let worker_release = released.clone();
        let worker_calls = calls.clone();
        let worker_running = running.clone();
        let worker_peak = peak.clone();
        let runner: Arc<websocket::Runner> = Arc::new(move |_, id, cancelled, observer| {
            worker_calls.lock().unwrap().push(id.clone());
            let n = worker_running.fetch_add(1, Ordering::SeqCst) + 1;
            worker_peak.fetch_max(n, Ordering::SeqCst);
            let result = (|| {
                observer(json!({"itineraries":[{"id":id}]}))?;
                let end = Instant::now() + Duration::from_secs(5);
                // Deliberately hold cancelled workers until the test releases
                // them, modelling a non-interruptible OSR/point-search phase.
                while !worker_release.lock().unwrap().contains(&id)
                    && !(id.starts_with("disconnect") && cancelled.load(Ordering::Relaxed))
                {
                    anyhow::ensure!(Instant::now() < end, "test worker timed out");
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(json!({"id":id,"cancelled":cancelled.load(Ordering::Relaxed)}))
            })();
            worker_running.fetch_sub(1, Ordering::SeqCst);
            result
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = HttpServer::new(move || {
            App::new().app_data(web::Data::new(runner.clone())).route(
                "/ws",
                web::get().to(
                    |request, payload, runner: web::Data<Arc<websocket::Runner>>| async move {
                        websocket::start(request, payload, runner.get_ref().clone())
                    },
                ),
            )
        })
        .workers(1)
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        let (response, mut socket) = awc::Client::new()
            .ws(format!("http://{address}/ws"))
            .protocols(["edelweiss.multiplex.v1"])
            .connect()
            .await
            .unwrap();
        assert_eq!(
            response.headers().get("sec-websocket-protocol").unwrap().to_str().unwrap(),
            "edelweiss.multiplex.v1"
        );

        macro_rules! send {
            ($value:expr) => {{
                socket.send(ws::Message::Text($value.to_string().into())).await.unwrap();
            }};
        }
        for id in ["initial", "before", "after"] {
            send!(json!({"type":"route","requestId":id,"query":{"page":id}}));
            let accepted = receive!(socket);
            assert_eq!(accepted["type"], "accepted");
            assert_eq!(accepted["requestId"], id);
            let snapshot = receive!(socket);
            assert_eq!(snapshot["requestId"], id);
            assert_eq!(snapshot["sequence"], 1);
        }
        assert_eq!(running.load(Ordering::SeqCst), 3);
        assert_eq!(peak.load(Ordering::SeqCst), 3);

        // A duplicate must not spawn a fourth worker or cancel the others.
        send!(json!({"type":"route","requestId":"before","query":{"page":"before"}}));
        assert_eq!(receive!(socket)["duplicate"], true);
        send!(json!({"type":"cancel","requestId":"before"}));
        assert_eq!(receive!(socket)["type"], "cancelling");
        released.lock().unwrap().insert("after".into());
        let completed = receive!(socket);
        assert_eq!(completed["requestId"], "after");
        assert_eq!(completed["type"], "complete");
        assert_eq!(completed["response"]["cancelled"], false);
        send!(json!({"type":"route","requestId":"after2","query":{}}));
        assert_eq!(receive!(socket)["type"], "accepted");
        assert_eq!(receive!(socket)["requestId"], "after2");

        // Fill the bounded queue while all three slots are occupied.
        for id in ["queued1", "queued2", "queued3"] {
            send!(json!({"type":"route","requestId":id,"query":{}}));
            assert_eq!(receive!(socket)["type"], "queued");
        }
        send!(json!({"type":"route","requestId":"queued1","query":{}}));
        assert_eq!(receive!(socket)["duplicate"], true);
        send!(json!({"type":"route","requestId":"queued1","query":{"changed":true}}));
        assert_eq!(receive!(socket)["type"], "error");
        send!(json!({"type":"route","requestId":"overflow","query":{}}));
        assert_eq!(receive!(socket)["type"], "error");

        // New destination discards queued pages, and subsequent destination
        // edits replace the queued search without rejecting the newest one.
        send!(json!({"type":"route","requestId":"edit1","replaceAll":true,"query":{"to":"B"}}));
        for id in ["queued1", "queued2", "queued3"] {
            let event = receive!(socket);
            assert_eq!(event["type"], "cancelled");
            assert_eq!(event["requestId"], id);
        }
        assert_eq!(receive!(socket)["requestId"], "edit1");
        send!(json!({"type":"route","requestId":"edit2","replaceAll":true,"query":{"to":"C"}}));
        let cancelled = receive!(socket);
        assert_eq!(cancelled["type"], "cancelled");
        assert_eq!(cancelled["requestId"], "edit1");
        let queued = receive!(socket);
        assert_eq!(queued["type"], "queued");
        assert_eq!(queued["requestId"], "edit2");

        released.lock().unwrap().insert("before".into());
        let cancelled = receive!(socket);
        assert_eq!(cancelled["type"], "cancelled");
        assert_eq!(cancelled["requestId"], "before");
        let accepted = receive!(socket);
        assert_eq!(accepted["type"], "accepted");
        assert_eq!(accepted["requestId"], "edit2");
        assert_eq!(receive!(socket)["requestId"], "edit2");
        assert!(!calls.lock().unwrap().iter().any(|id| id == "edit1" || id.starts_with("queued")));
        assert_eq!(peak.load(Ordering::SeqCst), 3);

        released.lock().unwrap().insert("edit2".into());
        let complete = receive!(socket);
        assert_eq!(complete["requestId"], "edit2");
        assert_eq!(complete["type"], "complete");
        assert_eq!(complete["response"]["cancelled"], false);
        for id in ["initial", "after2"] {
            released.lock().unwrap().insert(id.into());
            let event = receive!(socket);
            assert_eq!(event["requestId"], id);
            assert_eq!(event["type"], "cancelled");
        }

        // Disconnect propagates cancellation to every worker on the socket.
        for id in ["disconnect1", "disconnect2", "disconnect3"] {
            send!(json!({"type":"route","requestId":id,"query":{}}));
            assert_eq!(receive!(socket)["type"], "accepted");
            assert_eq!(receive!(socket)["requestId"], id);
        }
        drop(socket);
        actix_web::rt::time::timeout(Duration::from_secs(3), async {
            while running.load(Ordering::SeqCst) != 0 {
                actix_web::rt::time::sleep(Duration::from_millis(1)).await;
            }
        }).await.unwrap();
        handle.stop(true).await;
    }
}
