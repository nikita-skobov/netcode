use std::{net::SocketAddr, time::Duration};
use futures_util::{sink::SinkExt, stream::StreamExt};
use axum::{body::{Body, Bytes}, extract::{ConnectInfo, OriginalUri, WebSocketUpgrade}, http::Response, routing::{MethodRouter, any}};
use axum_extra::TypedHeader;
use tokio::{sync::mpsc::{Sender, UnboundedReceiver, UnboundedSender}, time::Instant};
use crate::{Action, ClientConnection, MpscReceiver, MpscUnboundedSender, NetServerContext, ServerMessage, ServerWsMessage, TickBatch, deser_from_bytes, run_simulation, ser_to_bytes};

pub use axum;
pub use axum_extra;
pub use tokio;
pub use futures_util;


impl<T> MpscReceiver<T> for tokio::sync::mpsc::Receiver<T> {
    fn blocking_recv(&mut self) -> Option<T> {
        self.blocking_recv()
    }
}

impl<T> MpscUnboundedSender<T> for tokio::sync::mpsc::UnboundedSender<T> {
    fn send(&self, message: T) -> Result<(), T> {
        self.send(message).map_err(|e| e.0)
    }
}

pub async fn run_tick_message_batcher<ClientID, Message, State>(
    tick_duration: Duration,
    mut server_msg_rx: UnboundedReceiver<ServerMessage<ClientID, Message, UnboundedSender<ServerWsMessage<ClientID, State>>>>,
    sync_tx: Sender<TickBatch<ClientID, Message, UnboundedSender<ServerWsMessage<ClientID, State>>>>
) {
    // a reasonable default number of messages that might be in 1 tick.
    // this allocation will grow monatonically as needed due to preserving the capacity across swaps
    const INITIAL_BATCH_CAPACITY: usize = 1000;
    let mut batch = Vec::with_capacity(INITIAL_BATCH_CAPACITY);
    let mut next_tick_due_at_approx = Instant::now() + tick_duration;
    loop {
        // try to receive all user messages until the tick is due (when interval.tick() yields)
        'waitloop: loop {
            tokio::select! {
                // biased is important: we don't allow the recv() to starve
                // the tick batching. we want the sleep to be evaluated first
                biased;
                _ = tokio::time::sleep_until(next_tick_due_at_approx) => {
                    // time to process the tick
                    next_tick_due_at_approx = Instant::now() + tick_duration;
                    break;
                }
                msg = server_msg_rx.recv() => {
                    match msg {
                        Some(msg) => batch.push(msg),
                        // no more messages will be received. can close now
                        None => return,
                    }
                }
            };
            // try to process all messages that we have available without yielding to the async runtime
            // and avoid iterating try_recv for more time than we have available until the tick is due
            while Instant::now() < next_tick_due_at_approx {
                if let Ok(msg) = server_msg_rx.try_recv() {
                    batch.push(msg);
                } else {
                    continue 'waitloop;
                }
            }
            // if we get here it means there's still messages in the channel, but we're at the tick due time
            // so instead of yielding to the async runtime we can process the batch we have now:
            next_tick_due_at_approx = Instant::now() + tick_duration;
            break;
        }
        let desired_cap = batch.capacity();
        let moved_batch = std::mem::replace(&mut batch, Vec::with_capacity(desired_cap));
        if let Err(_) = sync_tx.send(TickBatch { batch: moved_batch }).await {
            eprintln!("failed to send tick batch. sync channel has closed?");
            break;
        }
    }
}

pub fn run_netcode<ServerContext>(
    ctx: ServerContext
) -> MethodRouter
    where ServerContext: NetServerContext
{
    let connection_ctx = ctx.get_connection_context();
    let tick_duration = Duration::from_millis(ServerContext::TICK_DURATION_MS);
    let (
        server_msg_tx,
        server_msg_rx
    ) = tokio::sync::mpsc::unbounded_channel::<ServerMessage<ServerContext::ClientID, ServerContext::Message, UnboundedSender<ServerWsMessage<ServerContext::ClientID, ServerContext::State>>>>();
    let (
        sync_tx,
        sync_rx
    ) = tokio::sync::mpsc::channel::<TickBatch<ServerContext::ClientID, ServerContext::Message, UnboundedSender<ServerWsMessage<ServerContext::ClientID, ServerContext::State>>>>(1);
    tokio::task::spawn_blocking(move || {
        run_simulation(ctx, sync_rx);
    });
    tokio::task::spawn(async move {
        run_tick_message_batcher(tick_duration, server_msg_rx, sync_tx).await;
    });
    let ws_handler = move |
        ws: WebSocketUpgrade,
        OriginalUri(uri): OriginalUri,
        user_agent: Option<TypedHeader<headers::UserAgent>>,
        ConnectInfo(addr): ConnectInfo<SocketAddr>
    | {
        let client_connection = ClientConnection {
            path: uri.path().to_string(),
            socket_addr: addr,
            user_agent: user_agent.map(|x| x.to_string()),
        };
        async move {
            let res = ServerContext::client_can_connect(connection_ctx, client_connection).await;
            let client_id = match res {
                Ok(o) => o,
                Err(e) => {
                    eprintln!("blocking client: {}", e);
                    return Response::new(Body::empty());
                }
            };
            ws.on_upgrade(move |mut socket| {
                async move {
                    let (
                        client_state_msg_tx,
                        mut client_state_msg_rx
                    ) = tokio::sync::mpsc::unbounded_channel::<ServerWsMessage<ServerContext::ClientID, ServerContext::State>>();
                    let server_msg: ServerWsMessage<ServerContext::ClientID, ServerContext::State> = ServerWsMessage::ClientConnected(client_id.clone(), ServerContext::TICK_DURATION_MS);
                    let serialized_client_id_msg = match ser_to_bytes(&server_msg) {
                        Ok(serialized_client_id) => serialized_client_id,
                        Err(e) => {
                            eprintln!("failed to serialize client id: {:?}", e);
                            return;
                        }
                    };
                    if let Err(e) = socket.send(axum::extract::ws::Message::Binary(Bytes::from(serialized_client_id_msg))).await {
                        eprintln!("failed to notify client of their id: {:?}", e);
                        return;
                    }
                    if let Err(_) = server_msg_tx.send(ServerMessage::ClientConnected(client_id.clone(), client_state_msg_tx)) {
                        eprintln!("failed to send initial client connected server message. dropping client connection");
                        let _ = socket.close().await;
                        return;
                    }
                    let (mut sender, mut receiver) = socket.split();
                    tokio::task::spawn(async move {
                        let mut last_known_client_tick = None;
                        while let Some(Ok(msg)) = receiver.next().await {
                            let client_msg: Result<Action<ServerContext::Message>, String> = match msg {
                                axum::extract::ws::Message::Text(_) => {
                                    eprintln!("client sent text websocket message. not supported. closing");
                                    break;
                                }
                                axum::extract::ws::Message::Binary(bytes) => deser_from_bytes(&bytes),
                                axum::extract::ws::Message::Ping(_) |
                                axum::extract::ws::Message::Pong(_) => {
                                    continue;
                                }
                                axum::extract::ws::Message::Close(close_frame) => {
                                    let reason = close_frame.map(|x| format!("code:{}.reason:{}.", x.code, x.reason)).unwrap_or_else(|| "no close frame".to_string());
                                    eprintln!("client {:?} closed connection: {}", client_id, reason);
                                    break;
                                }
                            };
                            let client_msg = match client_msg {
                                Ok(o) => o,
                                Err(e) => {
                                    eprintln!("client sent message that failed to deserialize. dropping client. deser error: {:?}", e);
                                    break;
                                }
                            };
                            // cheat detection: client cannot use a tick older than a known tick that they've already sent
                            if let Some(last_tick) = last_known_client_tick {
                                if last_tick > client_msg.tick {
                                    eprintln!("client sent an action with tick {} which is greater than their last sent tick {}", client_msg.tick, last_tick);
                                    break;
                                }
                            }
                            last_known_client_tick = Some(client_msg.tick);
                            if let Err(_) = server_msg_tx.send(ServerMessage::ClientMessage((client_id.clone(), client_msg))) {
                                eprintln!("failed to send client message to server. dropping client connection");
                                break;
                            }
                        }
                        // client disconnected here
                        let _ = server_msg_tx.send(ServerMessage::ClientDisconnected(client_id));
                    });
                    tokio::task::spawn(async move {
                        while let Some(msg) = client_state_msg_rx.recv().await {
                            match ser_to_bytes(&msg) {
                                Ok(state_serialized) => {
                                    if let Err(e) = sender.send(axum::extract::ws::Message::Binary(Bytes::from(state_serialized))).await {
                                        eprintln!("failed to send serialized state to client: {:?}", e);
                                        break;
                                    }
                                }
                                Err(e) => {
                                    eprintln!("failed to serialize state copy for client: {:?}", e);
                                    break;
                                }
                            }
                        }
                    });
                }
            })
        }
    };
    any(ws_handler)
}

#[cfg(test)]
mod test {
    use tokio::{task::JoinSet, time::Instant};
    use super::*;

    /// test is visual. inspect the output. ensure the delay does not grow more than 20ms
    /// and that the batch size is reasonable.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn tick_batcher_doesnt_get_starved() {
        let tick_duration = Duration::from_millis(20);
        let (server_msg_tx, server_msg_rx) = tokio::sync::mpsc::unbounded_channel();
        let (sync_tx, mut sync_rx) = tokio::sync::mpsc::channel(1);
        tokio::task::spawn(async move {
            run_tick_message_batcher::<u32, String, ()>(tick_duration, server_msg_rx, sync_tx).await;
        });
        let num_tasks = 6;
        let num_messages = 1_000_000;
        // spin up 8 threads that will imitate user channels sending messages to the batcher:
        let mut join_set = JoinSet::new();
        for _ in 0..num_tasks {
            let tx = server_msg_tx.clone();
            join_set.spawn(async move {
                let (ws_tx, mut ws_rx) = tokio::sync::mpsc::channel(num_messages);
                for seq in 0..num_messages {
                    ws_tx.send(ServerMessage::ClientMessage((2, Action {
                        seq: seq as _,
                        timestamp: 0,
                        tick: 0,
                        user_action: "hello".to_string()
                    }))).await.unwrap();
                }
                drop(ws_tx);
                while let Some(msg) = ws_rx.recv().await {
                    tx.send(msg).unwrap();
                }
            });
        }
        let num_received = tokio::task::spawn_blocking(move || {
            let mut num_received = 0;
            // analyze number of messages in the batch:
            let mut last_batch_received: Option<Instant> = None;
            while let Some(batch) = sync_rx.blocking_recv() {
                num_received += batch.batch.len();
                let delay = match last_batch_received {
                    Some(x) => x.elapsed().as_millis(),
                    None => 0
                };
                last_batch_received = Some(Instant::now());
                println!("batch size: {} delay={}ms", batch.batch.len(), delay);
                if num_received >= num_tasks * num_messages {
                    break;
                }
            }
            num_received
        });
        join_set.join_all().await;
        let num_received = num_received.await.unwrap();
        assert_eq!(num_received, num_tasks * num_messages);
    }
}
