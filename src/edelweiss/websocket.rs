//! Transport only: the supplied runner is also used by the HTTP endpoint.
use actix::{Actor, ActorContext, AsyncContext, StreamHandler};
use actix_web::{Error, HttpRequest, HttpResponse, web};
use actix_web_actors::ws;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Notify, Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;

const MULTIPLEX_PROTOCOL: &str = "edelweiss.multiplex.v1";
const MAX_MULTIPLEX_ACTIVE: usize = 3;
const MAX_MULTIPLEX_PENDING: usize = 3;
const MAX_IDENTITIES: usize = 128;

// Bound opted-in WebSocket work across all sockets, not just within one
// connection. Legacy WS and HTTP admission are deliberately unchanged.
fn multiplex_slots() -> Arc<Semaphore> {
    static SLOTS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    SLOTS
        .get_or_init(|| {
            let limit = std::env::var("EDELWEISS_WS_MULTIPLEX_WORKERS")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|n| (1..=1024).contains(n))
                .unwrap_or(8);
            Arc::new(Semaphore::new(limit))
        })
        .clone()
}

pub type Runner = dyn Fn(
        Value,
        String,
        Arc<AtomicBool>,
        &mut (dyn FnMut(Value) -> anyhow::Result<()> + Send),
    ) -> anyhow::Result<Value>
    + Send
    + Sync;

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Route {
        #[serde(rename = "requestId")]
        request_id: String,
        query: Value,
        #[serde(default, rename = "replaceAll")]
        replace_all: bool,
    },
    Cancel {
        #[serde(rename = "requestId")]
        request_id: String,
    },
}

struct Active {
    cancelled: Arc<AtomicBool>,
    cancel_signal: Arc<Notify>,
}

impl Active {
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Relaxed);
        self.cancel_signal.notify_one();
    }
}

struct Pending {
    id: String,
    query: Value,
}

struct Output {
    id: String,
    value: Value,
    finished: bool,
}

struct Socket {
    runner: Arc<Runner>,
    multiplex: bool,
    active: HashMap<String, Active>,
    pending: VecDeque<Pending>,
    heartbeat: Instant,
    identities: HashMap<String, String>,
    sender: mpsc::Sender<Output>,
    receiver: Option<mpsc::Receiver<Output>>,
}

pub fn start(
    request: HttpRequest,
    payload: web::Payload,
    runner: Arc<Runner>,
) -> Result<HttpResponse, Error> {
    let multiplex = request
        .headers()
        .get_all(actix_web::http::header::SEC_WEBSOCKET_PROTOCOL)
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|protocol| protocol.trim() == MULTIPLEX_PROTOCOL);
    let (sender, receiver) = mpsc::channel(2);
    ws::WsResponseBuilder::new(
        Socket {
            runner,
            multiplex,
            active: HashMap::new(),
            pending: VecDeque::new(),
            heartbeat: Instant::now(),
            sender,
            receiver: Some(receiver),
            identities: HashMap::new(),
        },
        &request,
        payload,
    )
    .protocols(&[MULTIPLEX_PROTOCOL])
    .frame_size(64 * 1024)
    .start()
}

impl Socket {
    fn error(ctx: &mut ws::WebsocketContext<Self>, id: Option<&str>, message: &str) {
        ctx.text(json!({"type":"error", "requestId":id, "message":message}).to_string());
    }

    fn active_limit(&self) -> usize {
        if self.multiplex {
            MAX_MULTIPLEX_ACTIVE
        } else {
            1
        }
    }

    fn command(&mut self, command: Command, ctx: &mut ws::WebsocketContext<Self>) {
        match command {
            Command::Cancel { request_id } => {
                if let Some(active) = self.active.get(&request_id) {
                    active.cancel();
                    ctx.text(json!({"type":"cancelling","requestId":request_id}).to_string());
                } else if let Some(index) = self.pending.iter().position(|p| p.id == request_id) {
                    self.pending.remove(index);
                    ctx.text(json!({"type":"cancelled","requestId":request_id}).to_string());
                } else {
                    Self::error(ctx, Some(&request_id), "request is not active");
                }
            }
            Command::Route {
                request_id,
                query,
                replace_all,
            } => {
                if request_id.is_empty() || request_id.len() > 128 {
                    Self::error(
                        ctx,
                        Some(&request_id),
                        "requestId must contain 1..128 bytes",
                    );
                    return;
                }
                if replace_all && !self.multiplex {
                    Self::error(
                        ctx,
                        Some(&request_id),
                        "replaceAll requires edelweiss.multiplex.v1",
                    );
                    return;
                }
                let fingerprint = match super::pagination::digest(&query) {
                    Ok(value) => value,
                    Err(error) => {
                        Self::error(ctx, Some(&request_id), &error.to_string());
                        return;
                    }
                };
                if let Some(known) = self.identities.get(&request_id) {
                    if known != &fingerprint {
                        Self::error(
                            ctx,
                            Some(&request_id),
                            "requestId already identifies a different query",
                        );
                        return;
                    }
                } else if self.identities.len() >= MAX_IDENTITIES {
                    Self::error(
                        ctx,
                        Some(&request_id),
                        "request ID history is full; reconnect to start a new session",
                    );
                    return;
                }
                if self.active.contains_key(&request_id) {
                    ctx.text(
                        json!({"type":"accepted","requestId":request_id,"duplicate":true})
                            .to_string(),
                    );
                    return;
                }
                if self.pending.iter().any(|p| p.id == request_id) {
                    ctx.text(
                        json!({"type":"queued","requestId":request_id,"duplicate":true})
                            .to_string(),
                    );
                    return;
                }

                if self.multiplex {
                    if replace_all {
                        // A new search generation supersedes every older queued and
                        // active request. Cancelled workers retain their slots until
                        // they actually return; repeated edits keep only the latest.
                        for active in self.active.values() {
                            active.cancel();
                        }
                        for pending in self.pending.drain(..) {
                            ctx.text(
                                json!({"type":"cancelled","requestId":pending.id}).to_string(),
                            );
                        }
                    }
                    if self.active.len() >= self.active_limit() {
                        if self.pending.len() >= MAX_MULTIPLEX_PENDING {
                            Self::error(ctx, Some(&request_id), "routing queue is full");
                            return;
                        }
                        self.identities.insert(request_id.clone(), fingerprint);
                        ctx.text(
                            json!({"type":"queued","requestId":request_id,"duplicate":false})
                                .to_string(),
                        );
                        self.pending.push_back(Pending {
                            id: request_id,
                            query,
                        });
                        return;
                    }
                } else if let Some((active_id, active)) = self.active.iter().next() {
                    // Preserve the original one-worker, one-replacement protocol.
                    if !self.pending.is_empty() {
                        Self::error(
                            ctx,
                            Some(&request_id),
                            "one replacement request is already queued",
                        );
                        return;
                    }
                    active.cancel();
                    ctx.text(json!({"type":"queued","requestId":request_id,"replacesRequestId":active_id}).to_string());
                    self.identities.insert(request_id.clone(), fingerprint);
                    self.pending.push_back(Pending {
                        id: request_id,
                        query,
                    });
                    return;
                }
                self.identities.insert(request_id.clone(), fingerprint);
                self.launch(
                    Pending {
                        id: request_id,
                        query,
                    },
                    ctx,
                );
            }
        }
    }

    fn launch(&mut self, pending: Pending, ctx: &mut ws::WebsocketContext<Self>) {
        let Pending {
            id: request_id,
            query,
        } = pending;
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_signal = Arc::new(Notify::new());
        self.active.insert(
            request_id.clone(),
            Active {
                cancelled: cancelled.clone(),
                cancel_signal: cancel_signal.clone(),
            },
        );
        ctx.text(json!({"type":"accepted","requestId":request_id,"duplicate":false}).to_string());
        let runner = self.runner.clone();
        let sender = self.sender.clone();
        let multiplex = self.multiplex;
        actix_web::rt::spawn(async move {
            // Admission waits asynchronously; cancelling an admitted-but-not-yet
            // running request must not consume a blocking thread or RAPTOR state.
            let permit = if multiplex {
                let slots = multiplex_slots();
                tokio::select! {
                    biased;
                    _ = cancel_signal.notified() => None,
                    result = actix_web::rt::time::timeout(Duration::from_secs(10), slots.acquire_owned()) => {
                        result.ok().and_then(Result::ok)
                    }
                }
            } else {
                None
            };
            let value = if cancelled.load(Ordering::Relaxed) {
                json!({"type":"cancelled","requestId":request_id})
            } else if multiplex && permit.is_none() {
                json!({"type":"error","requestId":request_id,"message":"routing capacity unavailable; retry"})
            } else {
                let worker_id = request_id.clone();
                let worker_sender = sender.clone();
                let worker_cancel = cancelled.clone();
                let result = web::block(move || {
                    // Hold the global slot until the blocking worker really exits.
                    let _permit = permit;
                    anyhow::ensure!(!worker_cancel.load(Ordering::Relaxed), "routing cancelled");
                    let mut sequence = 0_u64;
                    let observer_cancel = worker_cancel.clone();
                    runner(query, worker_id.clone(), worker_cancel, &mut |response| {
                        anyhow::ensure!(!observer_cancel.load(Ordering::Relaxed), "routing cancelled");
                        sequence += 1;
                        worker_sender.blocking_send(Output { id: worker_id.clone(), finished: false,
                            value: json!({"type":"snapshot","requestId":worker_id,"sequence":sequence,"response":response}) })
                            .map_err(|_| anyhow::anyhow!("websocket disconnected"))
                    })
                }).await;
                if cancelled.load(Ordering::Relaxed) {
                    json!({"type":"cancelled","requestId":request_id})
                } else {
                    match result {
                        Ok(Ok(response)) => {
                            json!({"type":"complete","requestId":request_id,"response":response})
                        }
                        Ok(Err(error)) => {
                            json!({"type":"error","requestId":request_id,"message":error.to_string()})
                        }
                        Err(error) => {
                            json!({"type":"error","requestId":request_id,"message":error.to_string()})
                        }
                    }
                }
            };
            let _ = sender
                .send(Output {
                    id: request_id,
                    value,
                    finished: true,
                })
                .await;
        });
    }

    fn drain_pending(&mut self, ctx: &mut ws::WebsocketContext<Self>) {
        while self.active.len() < self.active_limit() {
            let Some(pending) = self.pending.pop_front() else {
                break;
            };
            self.launch(pending, ctx);
        }
    }
}

impl Actor for Socket {
    type Context = ws::WebsocketContext<Self>;
    fn started(&mut self, ctx: &mut Self::Context) {
        ctx.add_stream(ReceiverStream::new(self.receiver.take().unwrap()));
        ctx.run_interval(Duration::from_secs(15), |actor, ctx| {
            if actor.heartbeat.elapsed() > Duration::from_secs(45) {
                ctx.stop();
            } else {
                ctx.ping(b"edelweiss");
            }
        });
    }
    fn stopped(&mut self, _: &mut Self::Context) {
        for active in self.active.values() {
            active.cancel();
        }
        self.pending.clear();
    }
}
impl StreamHandler<Output> for Socket {
    fn handle(&mut self, output: Output, ctx: &mut Self::Context) {
        if let Some(active) = self.active.get(&output.id) {
            let cancelled = active.cancelled.load(Ordering::Relaxed);
            if output.finished {
                // Cancellation may race a final frame already enqueued by the worker.
                let value = if cancelled {
                    json!({"type":"cancelled","requestId":output.id})
                } else {
                    output.value
                };
                ctx.text(value.to_string());
                self.active.remove(&output.id);
                self.drain_pending(ctx);
            } else if !cancelled {
                ctx.text(output.value.to_string());
            }
        }
    }
}
impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for Socket {
    fn handle(&mut self, message: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match message {
            Ok(ws::Message::Ping(bytes)) => {
                self.heartbeat = Instant::now();
                ctx.pong(&bytes);
            }
            Ok(ws::Message::Pong(_)) => {
                self.heartbeat = Instant::now();
            }
            Ok(ws::Message::Text(text)) => {
                self.heartbeat = Instant::now();
                match serde_json::from_str(&text) {
                    Ok(command) => self.command(command, ctx),
                    Err(error) => Self::error(ctx, None, &error.to_string()),
                }
            }
            Ok(ws::Message::Close(reason)) => {
                ctx.close(reason);
                ctx.stop();
            }
            _ => {
                ctx.close(None);
                ctx.stop();
            }
        }
    }
    fn finished(&mut self, ctx: &mut Self::Context) {
        ctx.stop();
    }
}
