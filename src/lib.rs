use std::{collections::{HashMap, HashSet}, hash::Hash, net::SocketAddr, time::Instant};
use std::fmt::Debug;

use postcard::ser_flavors::AllocVec;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

#[cfg(feature = "server")]
pub mod server;

#[cfg(feature = "ws")]
pub mod ws;

/// facade on top of tokio mpsc receiver.
/// we do this to allow the user to define all their types in 1 shared crate that can be
/// compiled for wasm. otherwise if tokio is in the dependency tree it cant be compiled for wasm
pub trait MpscReceiver<T> {
    fn blocking_recv(&mut self) -> Option<T>;
}

/// facade on top of tokio mpsc unbounded receiver.
/// we do this to allow the user to define all their types in 1 shared crate that can be
/// compiled for wasm. otherwise if tokio is in the dependency tree it cant be compiled for wasm
pub trait MpscUnboundedSender<T> {
    fn send(&self, message: T) -> Result<(), T>;
}

pub fn ser_to_bytes<T: Serialize>(obj: &T) -> Result<Vec<u8>, String> {
    postcard::serialize_with_flavor(obj, AllocVec::new())
        .map_err(|e| format!("failed to serialize to binary: {:?}", e))
}

pub fn deser_from_bytes<T: DeserializeOwned>(data: &[u8]) -> Result<T, String> {
    postcard::from_bytes(data)
        .map_err(|e| format!("failed to deserialize from bytes: {:?}", e))
}

pub struct ReceivedState<S> {
    pub timestamp: u64,
    pub tick: u64,
    pub state: S,
    pub last_seq_ack: u32,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum ServerWsMessage<C, S> {
    /// client id, tick_duration_ms
    ClientConnected(C, u64),
    State(ServerStateMessage<S>)
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ServerStateMessage<S> {
    pub tick: u64,
    pub delay: u64,
    pub state: S,
    pub last_seq_ack: u32,
}

#[derive(Serialize, Deserialize)]
pub struct Action<A> {
    /// sequence number. incremented per client across all their actions
    pub seq: u32,
    /// the *real time* timestamp of when the action was sent. this is NOT the render_timestamp
    /// which is in the past. this timestamp can be compared against the timestamp passed to
    /// reconcile_action which also receives the current timestamp
    /// NOTE: this field is skipped for serialization/deserialization because the server does not care
    /// when an action occurred, only in which tick it was processed
    #[serde(skip)]
    pub timestamp: u64,
    pub tick: u64,
    pub user_action: A,
}

/// trait for certain client actions that are needed for keeping track of objects in the client's state
pub trait NetClientContext {
    type UserAction;
    type ReconciledState;
    type InterpolatedState;
    type ClientID: Clone;

    /// called once the client receives the ClientConnected message from the server which informs
    /// the client its id, and the server's tick duration in milliseconds. can be used for initialization logic
    fn on_connect(&mut self, _client_id: &Self::ClientID, _tick_duration_ms: u64) {}

    /// called from send_user_inputs every time an input gets sent to the server. this allows
    /// exactly once special handling of actions if needed. the default implementation is a noop.
    fn handle_sent_action(&mut self, _client_id: Self::ClientID, _action: &Action<Self::UserAction>) {}

    /// called every frame to check if an action should be removed from the action list
    /// and therefore removed from the reconciliation. by default this simply removes every action already
    /// ACKd by the server, but this can optionally be customized by the user. Note that any action
    /// not removed must then be processed by `reconcile_action`
    fn should_remove_action(&mut self, _client_id: Self::ClientID, _current_timestamp: u64, action: &Action<Self::UserAction>, last_seq_ack: u32) -> bool {
        action.seq <= last_seq_ack
    }

    /// given a state snapshot, split it into 2 states, one for further reconciliation and one for interpolation.
    /// the interpolated state is essentially the state_snapshot with all reconcilable state objects removed.
    /// the reconciled state may be the same type as the interpolated state, or it may be different. up to the implementation to decide
    fn split_reconciled_state(&mut self, _client_id: Self::ClientID, state_snapshot: &Self::InterpolatedState) -> (Self::InterpolatedState, Self::ReconciledState);

    /// re-apply the action on top of the reconciled state. eg: when splitting the reconciled state you might split out
    /// the user's position, and then re-apply any un-acked movements of the user here.
    fn reconcile_action(&mut self, _client_id: Self::ClientID, current_timestamp: u64, reconciled_state: &mut Self::ReconciledState, action: &mut Action<Self::UserAction>);
}

/// the container object representing what the client can render each frame.
/// a frame is composed of two types of states:
/// - interpolated state: this is the interpolation of two state snapshots from the server
/// - reconciled state: this is the server state split out from state snapshots, and reconciled against any un-acked actions
pub struct RenderableState<S, R> {
    pub interpolated: S,
    pub reconciled: R,
}

pub struct ClientState<C: NetClientContext, A, S> {
    ctx: C,
    client_id: Option<C::ClientID>,
    server: StateSnapshotContainer<S>,
    tick_duration_ms: u64,
    seq: u32,
    actions: Vec<Action<A>>,
}

impl<C: NetClientContext, A, S> ClientState<C, A, S> {
    pub fn new(ctx: C) -> Self {
        Self {
            ctx,
            client_id: None,
            server: StateSnapshotContainer::default(),
            seq: 0,
            // default to 20 until server tells us the tick rate
            tick_duration_ms: 20,
            actions: vec![]
        }
    }
    /// returns the current sequence number, and increments self.seq
    fn inc_seq(&mut self) -> u32 {
        let current = self.seq;
        self.seq += 1;
        current
    }
}

impl<C: NetClientContext<UserAction = A, InterpolatedState = S>, A: Serialize, S: NetState> ClientState<C, A, S> {
    pub fn get_client_id(&self) -> &Option<C::ClientID> {
        &self.client_id
    }
    /// primary function to use on the client side.
    /// takes a list of inputs that will be drained and sent as Actions to the server
    /// and callback functions to do the sending, as well as a callback function to read any
    /// available server states.
    /// returns an option of a renderable state.
    /// returns None only for the first few frames when there are not 2 states to interpolate between.
    /// otherwise returns a RenderableState which has both an interpolated state and a reconciled state
    /// the interpolated state is interpolated between the 2 states that we are rendering between.
    /// the reconciled state is the predicted state that we have for the client based on
    /// actions that the server has not ACKd yet.
    pub fn process_frame(
        &mut self,
        current_timestamp: u64,
        inputs: &mut Vec<A>,
        send_cb: impl Fn(Vec<u8>),
        check_server_state_cb: impl Fn() -> Vec<ServerWsMessage<C::ClientID, S>>,
    ) -> Option<RenderableState<S, C::ReconciledState>> {
        let messages = check_server_state_cb();
        let mut server_state_messages = Vec::with_capacity(messages.len());
        for msg in messages {
            match msg {
                ServerWsMessage::ClientConnected(cid, tick_duration_ms) => {
                    self.ctx.on_connect(&cid, tick_duration_ms);
                    self.client_id = Some(cid);
                    self.tick_duration_ms = tick_duration_ms;
                    self.server.tick_duration_ms = tick_duration_ms;
                    self.server.render_timestamp_offset = tick_duration_ms;
                }
                ServerWsMessage::State(server_state_message) => {
                    server_state_messages.push(server_state_message);
                }
            }
        }
        let id = if let Some(id) = &self.client_id {
            id.clone()
        } else {
            return None
        };
        self.server.check_for_server_states(current_timestamp, move || server_state_messages);
        let (render_timestamp, pair) = self.server.get_state_snapshot_pair_with_render_timestamp(current_timestamp);
        let (tick, out) = match pair {
            StateSnapshotPair::FirstRenders => return None,
            StateSnapshotPair::Frozen(snapshot) => {
                let tick = snapshot.tick;
                let last_seq_ack = snapshot.last_seq_ack;
                let (interp_state, mut reconciled_state) = self.ctx.split_reconciled_state(id.clone(), snapshot.state);
                self.handle_reconciliation(last_seq_ack, current_timestamp, &mut reconciled_state);
                // we only have 1 state snapshot, so nothing to interpolate:
                (tick, Some(RenderableState { interpolated: interp_state, reconciled: reconciled_state }))
            },
            StateSnapshotPair::Pair(lower, higher) => {
                let tick = higher.tick;
                let last_seq_ack = higher.last_seq_ack;
                let lower_timestamp = lower.timestamp;
                let higher_timestamp = higher.timestamp;
                // even though we discard the reconciled state from the lower snapshot
                // we still need to perform the split to ensure the interpotable state doesnt have any objects
                // that are to be reconciled
                let (interp_state_lower, _) = self.ctx.split_reconciled_state(id.clone(), lower.state);
                let (interp_state_higher, mut reconciled_state) = self.ctx.split_reconciled_state(id.clone(), higher.state);
                self.handle_reconciliation(last_seq_ack, current_timestamp, &mut reconciled_state);
                let t = if render_timestamp > higher_timestamp {
                    // should never happen, but just in case clamp at 1.0
                    1.0
                } else if render_timestamp < lower_timestamp {
                    // should never happen, but just in case consider this 0
                    0.0
                } else {
                    // render timestamp between the two (as expected)
                    let duration = higher_timestamp.abs_diff(lower_timestamp);
                    (render_timestamp - lower_timestamp) as f32 / duration as f32
                };
                let interp_state = interp_state_lower.interpolate(&interp_state_higher, t);
                (tick, Some(RenderableState { interpolated: interp_state, reconciled: reconciled_state }))
            }
        };

        self.send_user_inputs(current_timestamp, tick, inputs, send_cb);
        out
    }
    pub fn send_user_inputs(&mut self, current_timestamp: u64, tick: u64, inputs: &mut Vec<A>, send_cb: impl Fn(Vec<u8>)) {
        let id = if let Some(id) = &self.client_id {
            id.clone()
        } else {
            return;
        };
        for input in inputs.drain(..) {
            let action = Action { seq: self.inc_seq(), tick, user_action: input, timestamp: current_timestamp };
            if let Ok(action_serialized) = ser_to_bytes(&action) {
                send_cb(action_serialized);
                self.ctx.handle_sent_action(id.clone(), &action);
                self.actions.push(action);
            }
        }
    }
    pub fn handle_reconciliation(&mut self, last_seq_ack: u32, current_timestamp: u64, reconciled_state: &mut C::ReconciledState) {
        let id = if let Some(id) = &self.client_id {
            id.clone()
        } else {
            return
        };
        self.actions.retain(|action| {
            !self.ctx.should_remove_action(id.clone(), current_timestamp, action, last_seq_ack)
        });
        for action in self.actions.iter_mut() {
            self.ctx.reconcile_action(id.clone(), current_timestamp, reconciled_state, action);
        }
    }
    pub fn get_renderable_state(
        &mut self,
        current_timestamp: u64,
        check_server_state_cb: impl Fn() -> Vec<ServerWsMessage<C::ClientID, S>>
    ) -> Option<RenderableState<S, C::ReconciledState>>{
        let mut inputs = vec![];
        self.process_frame(current_timestamp, &mut inputs, |_| {}, check_server_state_cb)
    }
}

pub struct ClientMessage<ClientID, M> {
    pub id: ClientID,
    pub message: Action<M>,
}

pub trait NetServerContext: Send + 'static {
    /// how often to run a tick. defaults to 20ms (ie: 50 times a second, ie 50hz)
    const TICK_DURATION_MS: u64 = 20;
    /// how many previous states to maintain. defaults to 4
    /// (assuming 20ms per tick this keeps up to 300ms of past states)
    const MAX_STATE_SNAPSHOT_LEN: usize = 15;
    /// used in the callback to `client_can_connect`. used for arbitrary context that may be needed
    /// when deciding if a client should be allowed to connect. example: a mutex containing an ip allow/block list
    type ConnectionContext: Clone + Send + Sync;
    type ClientID: Clone + Send + Sync + Serialize + Eq + Hash + Debug + 'static;
    type Message: DeserializeOwned + Send + NetAction<ServerContext = Self> + 'static;
    type State: Clone + Default + Send + Serialize + 'static;

    /// called before processing the messages in the queue for the current tick. defaults to noop
    fn before_process_tick(&mut self, _tick: u64, _state: &mut Self::State) {}

    /// called after processing the messages in the queue for the current tick. defaults to noop
    fn after_process_tick(&mut self, _tick: u64, _state: &mut Self::State) {}

    /// given a state copy that is about to be sent to this specific client
    /// optionally prune it to remove information that this client should not receive.
    /// defaults to noop.
    /// used for games with imperfect information, example: hiding other player positions
    /// if this player is behind an obstacle
    fn prune_state_for_client(&mut self, _state: &mut Self::State, _id: &Self::ClientID) {}

    /// return a copy of connection context. this must be a copy because this
    /// is passed to client_can_connect, which may be called on multiple threads concurrently
    fn get_connection_context(&self) -> Self::ConnectionContext;

    /// called once at the start of the simulation
    fn get_initial_state(&mut self) -> Self::State;

    fn on_client_connect(&mut self, state: &mut Self::State, id: &Self::ClientID);

    fn on_client_disconnect(&mut self, state: &mut Self::State, id: &Self::ClientID);

    /// called every time a client attempts to connect. if returning Ok(id)
    /// the client is allowed to connect and will be identified by the client id for the duration
    /// of the connection. otherwise return an error with a message describing why the client was blocked
    fn client_can_connect(ctx: Self::ConnectionContext, connection_info: ClientConnection) -> impl Future<Output = Result<Self::ClientID, String>> + Send;
}

pub struct ServerStateSnapshot<S> {
    pub tick: u64,
    pub state: S
}

pub struct TickContext<'a, S> {
    /// the current server tick. after all messages are processed, this value is sent to all
    /// clients alongside the state.
    pub server_tick: u64,
    /// the current state that is being modified.
    pub state: &'a mut S,
    /// server maintains a state snapshot history.
    /// past states are kept up to some amount as defined by
    /// the NetServerContext
    pub state_snapshots: &'a Vec<ServerStateSnapshot<S>>,
}

pub trait NetAction: Sized {
    type ServerContext: NetServerContext;
    fn handle_message<'a>(
        ctx: &mut Self::ServerContext,
        tick_context: TickContext<'a, <Self::ServerContext as NetServerContext>::State>,
        message: ClientMessage<<Self::ServerContext as NetServerContext>::ClientID, Self>
    );
}

pub struct ClientConnection {
    /// path of the websocket request to connect (eg `/ws/{name}`)
    pub path: String,
    pub socket_addr: SocketAddr,
    pub user_agent: Option<String>,
}

pub trait NetState: Clone {
    /// order matters. self should be the lower state, and higher is the higher state.
    /// t is a percentage between 0.0 and 1.0 representing how far into the
    /// transition from lower to higher the state is in.
    fn interpolate(&self, higher: &Self, t: f32) -> Self;
}

pub trait NetId {
    type Id: Hash + Eq;
    fn id(&self) -> Self::Id;
}

/// a net object is any object that is included in the game state returned by the server.
pub trait NetObject: Clone {
    /// special case where a net object existed in the collection in the lower state snapshot
    /// and does not exist in the higher state snapshot. the default implementation is to disappear
    /// the object in the interpolated state. ie: in all interpolated frames between snapshots the object
    /// is treated as if it's already gone (ie: this method returns None). if necessary you can
    /// implement this method and customize the behavior, eg: slowly fading the object out, etc.
    fn disappears(&self, _t: f32) -> Option<Self> {
        None
    }
    /// special case where a net object did not exist in the lower state snapshot
    /// and does exist in the higher state snapshot. the default implementation is to appear
    /// the object in the interpolated state. ie: in all interpolated frames between snapshots the object is treated
    /// as if it already exists (ie: this method returns Some(self)). if necessary you can implement this method and
    /// customize the behavior, eg: slowly fading the object in, etc.
    fn appears(&self, _t: f32) -> Option<Self> {
        Some(self.clone())
    }

    fn interpolate(&self, higher: &Self, t: f32) -> Self;
}

pub trait NetObjectCollection {
    fn interpolate(&self, higher: &Self, t: f32) -> Self where Self: Sized;
}

impl<K: Eq + Hash + Clone, T: NetObject> NetObjectCollection for HashMap<K, T> {
    fn interpolate(&self, higher: &Self, t: f32) -> Self where Self: Sized {
        let largest = self.len().max(higher.len());
        let mut out = HashMap::with_capacity(largest);
        for (lower_id, lower_obj) in self.iter() {
            match higher.get(lower_id) {
                Some(higher_obj) => {
                    out.insert(lower_id.clone(), lower_obj.interpolate(higher_obj, t));
                }
                None => {
                    // object exists in lower state but not in higher state. it is
                    // "disappearing". special case
                    match lower_obj.disappears(t) {
                        Some(obj_interp) =>  { out.insert(lower_id.clone(), obj_interp); },
                        None => {}
                    }
                }
            }
        }
        for (higher_id, higher_obj) in higher.iter() {
            if self.contains_key(higher_id) {
                // already processed
                continue;
            }
            match higher_obj.appears(t) {
                Some(obj_interp) => {
                    out.insert(higher_id.clone(), obj_interp);
                }
                None => {}
            }
        }
        out
    }
}

impl<T: NetId + NetObject> NetObjectCollection for Vec<T> {
    fn interpolate(&self, higher: &Self, t: f32) -> Self where Self: Sized {
        let largest = self.len().max(higher.len());
        let mut out = Vec::with_capacity(largest);
        let mut lower_ids = HashSet::new();
        for lower_obj in self.iter() {
            let id = lower_obj.id();
            match higher.iter().find(|x| x.id() == id) {
                Some(higher_obj) => {
                    lower_ids.insert(id);
                    out.push(lower_obj.interpolate(higher_obj, t));
                }
                None => {
                    // object exists in lower state but not in higher state. it is
                    // "disappearing". special case
                    match lower_obj.disappears(t) {
                        Some(obj_interp) => out.push(obj_interp),
                        None => {}
                    }
                }
            }
        }
        // need to check for any objects in higher that are not in lower
        for higher_obj in higher.iter() {
            let id = higher_obj.id();
            if lower_ids.contains(&id) {
                // this was already interpolated
                continue;
            }
            match higher_obj.appears(t) {
                Some(obj_interp) => out.push(obj_interp),
                None => {}
            }
        }
        out
    }
}

pub fn lerp(v0: f32, v1: f32, t: f32) -> f32 {
    v0 + (v1 - v0) * t
}

pub fn interpolate_collection<C: NetObjectCollection>(lower: &C, higher: &C, t: f32) -> C {
    lower.interpolate(higher, t)
}

pub struct StateSnapshotContainer<S> {
    states: Vec<ReceivedState<S>>,
    /// used to ensure states are monotonically increasing
    last_received_tick: u64,
    /// defaults to TICK_DURATION_MS. can dynamically grow monotonically if lag is detected
    render_timestamp_offset: u64,
    /// used for render_timestamp_offset state machine. if false (starting state) doesn't allow
    /// render-timestamp_offset to be adjusets. as soon as two states are observed, the render_timestamp_offset
    /// can be extended to account for lag.
    has_observed_two_states: bool,
    can_delete_states_before_timestamp: Option<u64>,
    tick_duration_ms: u64,
}

impl<S> Default for StateSnapshotContainer<S> {
    fn default() -> Self {
        Self {
            states: vec![],
            last_received_tick: 0,
            // defaults to 20 until server reports the value
            render_timestamp_offset: 20,
            tick_duration_ms: 20,
            has_observed_two_states: false,
            can_delete_states_before_timestamp: None,
        }
    }
}

impl<S> StateSnapshotContainer<S> {
    /// server returns (tick, delay, state) where delay is non-zero only if the server knows that it took longer than
    /// TICK_DURATION_MS to process
    pub fn check_for_server_states(&mut self, current_timestamp: u64, check_server_state_cb: impl FnOnce() -> Vec<ServerStateMessage<S>>,) {
        let mut last_tick_timestamp = self.states.last().map(|s| (s.timestamp, s.tick));
        for ServerStateMessage { tick, delay, state, last_seq_ack } in check_server_state_cb() {
            if tick <= self.last_received_tick {
                continue;
            }
            let use_timestamp = match last_tick_timestamp {
                Some((last_timestamp, last_tick)) => {
                    // use the max of when we expect the tick to have arrived
                    // and when it actually arrived. this ensures that we have at least TICK_DURATION_MS
                    // between state snapshots, while also capturing the timestamp difference if we get a very delayed tick
                    let diff_ticks = tick.saturating_sub(last_tick);
                    let expected_timestamp = last_timestamp + (self.tick_duration_ms * diff_ticks) + delay;
                    let use_timestamp = expected_timestamp.max(current_timestamp);
                    use_timestamp
                }
                None => {
                    current_timestamp
                }
            };
            self.last_received_tick = tick;
            last_tick_timestamp = Some((use_timestamp, tick));
            self.states.push(ReceivedState { timestamp: use_timestamp, tick, state, last_seq_ack });
        }
    }
    pub fn render_timestamp(&self, current_timestamp: u64) -> u64 {
        current_timestamp.saturating_sub(self.render_timestamp_offset)
    }
    /// must be called after check_for_server_states.
    /// if two states have been previously observed, sets the render_timestamp_offset to be equal to now - last_tick timestamp
    /// IFF there is no state after the current render time
    fn adjust_render_timestamp_offset(&mut self, current_timestamp: u64) {
        if !self.has_observed_two_states {
            return;
        }
        let render_timestamp = self.render_timestamp(current_timestamp);
        // should always have states since self.has_observed_to_states was true
        if let Some(ReceivedState { timestamp: last_tick_timestamp, .. }) = self.states.last() {
            if *last_tick_timestamp < render_timestamp {
                let desired_offset = current_timestamp.saturating_sub(*last_tick_timestamp);
                // ensure it's monatonically increasing: don't set it to a lower value than itself
                if desired_offset > self.render_timestamp_offset {
                    log::warn!("render offset increased from {}ms to {}ms", self.render_timestamp_offset, desired_offset);
                    self.render_timestamp_offset = desired_offset;
                }
            }
        }
    }
    pub fn get_state_snapshot_pair_with_render_timestamp<'a>(&'a mut self, current_timestamp: u64) -> (u64, StateSnapshotPair<'a, S>) {
        if let Some(up_to_timestamp) = self.can_delete_states_before_timestamp.take() {
            self.states.retain(|ReceivedState { timestamp, .. }| *timestamp >= up_to_timestamp);
        }
        self.adjust_render_timestamp_offset(current_timestamp);
        let render_timestamp = self.render_timestamp(current_timestamp);
        let mut lower_state: Option<_> = None;
        let mut higher_state: Option<_> = None;
        for ReceivedState { timestamp, state, last_seq_ack, tick } in self.states.iter() {
            if *timestamp <= render_timestamp {
                lower_state = Some(StateSnapshot {
                    state,
                    tick: *tick,
                    timestamp: *timestamp,
                    last_seq_ack: *last_seq_ack,
                });
                continue;
            }
            // timestamp > render_timestamp
            higher_state = Some(StateSnapshot {
                state,
                tick: *tick,
                timestamp: *timestamp,
                last_seq_ack: *last_seq_ack,
            });
            break;
        }
        if let Some(snapshot) = &lower_state {
            self.can_delete_states_before_timestamp = Some(snapshot.timestamp);
        }
        let pair = match (lower_state, higher_state) {
            (None, None) => StateSnapshotPair::FirstRenders,
            (None, Some(_)) => {
                // TODO: something is wrong if this happens. should never find a higher state
                // without having a lower state.. log or something here
                StateSnapshotPair::FirstRenders
            },
            (Some(snapshot), None) => {
                if self.has_observed_two_states {
                    // has lower state but no higher state.
                    // use lower state as-is without interpolation
                    StateSnapshotPair::Frozen(snapshot)
                } else {
                    StateSnapshotPair::FirstRenders
                }
            },
            (Some(lower), Some(higher)) => {
                self.has_observed_two_states = true;
                // have two state snapshots surrounding the render timestamp
                StateSnapshotPair::Pair(lower, higher)
            }
        };
        (render_timestamp, pair)
    }
    /// returns two state snapshots that surround the render_timestamp, or a frozen snapshot if
    /// there was lag and we don't have the next snapshot yet. otherwise if there's not been 2 states yet, returns
    /// FirstRenders which indicates the client is waiting to receive 2 states to interpolate between
    pub fn get_state_snapshot_pair<'a>(&'a mut self, current_timestamp: u64) -> StateSnapshotPair<'a, S> {
        let (_, state_snapshot_pair) = self.get_state_snapshot_pair_with_render_timestamp(current_timestamp);
        state_snapshot_pair
    }
}



/// USender must implement MpscUnboundedSender<ServerWsMessage<ServerContext::ClientID, ServerContext::State>>>
pub struct TickBatch<ClientID, M, USender> {
    pub batch: Vec<ServerMessage<ClientID, M, USender>>
}

/// USender must implement MpscUnboundedSender<ServerWsMessage<ServerContext::ClientID, ServerContext::State>>>
pub enum ServerMessage<ClientID, M, USender>{
    ClientConnected(ClientID, USender),
    ClientDisconnected(ClientID),
    ClientMessage((ClientID, Action<M>)),
}

/// USender must implement MpscUnboundedSender<ServerWsMessage<ServerContext::ClientID, ServerContext::State>>>
pub struct ClientSendHandle<USender> {
    pub last_seq_acked: u32,
    pub sender: USender,
}

pub fn run_simulation<ServerContext, Recv, USender>(
    mut ctx: ServerContext,
    mut sync_rx: Recv,
)
    where ServerContext: NetServerContext,
                   Recv: MpscReceiver<TickBatch<ServerContext::ClientID, ServerContext::Message, USender>>,
                USender: MpscUnboundedSender<ServerWsMessage<ServerContext::ClientID, ServerContext::State>>,
{
    let mut state = ctx.get_initial_state();
    let mut last_process_moment: Option<Instant> = None;
    let mut tick = 0;
    let mut client_handles = HashMap::new();
    let mut message_batch = Vec::with_capacity(10_000);
    let mut state_snapshots: Vec<ServerStateSnapshot<ServerContext::State>> = Vec::with_capacity(ServerContext::MAX_STATE_SNAPSHOT_LEN);
    while let Some(msg) = sync_rx.blocking_recv() {
        for msg in msg.batch {
            match msg {
                ServerMessage::ClientMessage((client_id, msg)) => {
                    message_batch.push(ClientMessage { id: client_id, message: msg });
                }
                ServerMessage::ClientConnected(client_id, sender) => {
                    ctx.on_client_connect(&mut state, &client_id);
                    client_handles.insert(client_id, ClientSendHandle {
                        last_seq_acked: 0,
                        sender
                    });
                }
                ServerMessage::ClientDisconnected(client_id) => {
                    // it's possible we already detected this disconnect event
                    // when we failed to send to the client, in which case its a noop
                    if client_handles.contains_key(&client_id) {
                        ctx.on_client_disconnect(&mut state, &client_id);
                    }
                }
            }
        }
        ctx.before_process_tick(tick, &mut state);
        for msg in message_batch.drain(..) {
            if let Some(client_handle) = client_handles.get_mut(&msg.id) {
                client_handle.last_seq_acked = client_handle.last_seq_acked.max(msg.message.seq);
            }
            let tick_context = TickContext {
                server_tick: tick,
                state: &mut state,
                state_snapshots: &state_snapshots,
            };
            ServerContext::Message::handle_message(&mut ctx, tick_context, msg);
        }
        ctx.after_process_tick(tick, &mut state);
        let delay: u64 = match last_process_moment.take() {
            Some(moment) => {
                let duration = moment.elapsed().as_millis() as u64;
                duration.saturating_sub(ServerContext::TICK_DURATION_MS)
            },
            None => 0
        };
        last_process_moment = Some(Instant::now());
        let this_tick = tick;
        tick += 1;
        if state_snapshots.len() == ServerContext::MAX_STATE_SNAPSHOT_LEN {
            state_snapshots.remove(0);
        }
        state_snapshots.push(ServerStateSnapshot { tick: this_tick, state: state.clone() });
        let mut remove_handles = vec![];
        for (id, handle) in client_handles.iter() {
            let mut state_clone = state.clone();
            ctx.prune_state_for_client(&mut state_clone, id);
            if let Err(_) = handle.sender.send(ServerWsMessage::State(ServerStateMessage {
                tick: this_tick,
                delay,
                state: state_clone,
                last_seq_ack: handle.last_seq_acked,
            })) {
                eprintln!("failed to send state update to {:?}", id);
                remove_handles.push(id.clone());
            }
        }
        for id in remove_handles {
            ctx.on_client_disconnect(&mut state, &id);
            client_handles.remove(&id);
        }
    }
}

#[derive(Debug)]
pub struct StateSnapshot<'a, S> {
    pub state: &'a S,
    pub tick: u64,
    pub timestamp: u64,
    pub last_seq_ack: u32
}

#[derive(Debug)]
pub enum StateSnapshotPair<'a, S> {
    /// we don't have any state snapshots yet, or we only have 1 and we can't interpolate yet
    FirstRenders,
    /// only have 1 state snapshot (no state snapshot > render_timestamp).
    /// in this case render this state snapshot as-is until we get a new state snapshot after this one.
    /// in effect this "freezes" rendering of the server authoritative objects
    Frozen(StateSnapshot<'a, S>),
    /// two state snapshots that can be interpolated between
    Pair(StateSnapshot<'a, S>, StateSnapshot<'a, S>),
}

#[cfg(test)]
mod test {
    use super::*;
    use std::assert_matches;

    const TICK_DURATION_MS: u64 = 20;

    impl From<(u64, u64, f32)> for ServerStateMessage<f32> {
        fn from(value: (u64, u64, f32)) -> Self {
            ServerStateMessage { tick: value.0, delay: value.1, state: value.2, last_seq_ack: 0 }
        }
    }

    #[test]
    fn first_render_cases() {
        let mut container: StateSnapshotContainer<f32> = StateSnapshotContainer::default();
        // empty container should give first renders:
        let pair = container.get_state_snapshot_pair(100);
        assert_matches!(pair, StateSnapshotPair::FirstRenders);
        // has only one state. came in at timestamp 100. tick 1. 0 delay. state is "2.0"
        container.check_for_server_states(100, || vec![(1, 0, 2.0).into()]);
        // render timestamp behind first state
        let pair = container.get_state_snapshot_pair(100);
        assert_matches!(pair, StateSnapshotPair::FirstRenders);
        let pair = container.get_state_snapshot_pair(110);
        assert_matches!(pair, StateSnapshotPair::FirstRenders);
        // render timestamp == first state
        let pair = container.get_state_snapshot_pair(120);
        assert_matches!(pair, StateSnapshotPair::FirstRenders);
        // render timestamp > first state
        let pair = container.get_state_snapshot_pair(130);
        assert_matches!(pair, StateSnapshotPair::FirstRenders);
    }

    #[test]
    fn tick_must_be_monotonically_increasing() {
        let mut container: StateSnapshotContainer<f32> = StateSnapshotContainer::default();
        // tick 1
        container.check_for_server_states(100, || vec![(1, 0, 2.0).into()]);
        assert_eq!(container.states.len(), 1);
        // tick 2
        container.check_for_server_states(100, || vec![(2, 0, 2.0).into()]);
        assert_eq!(container.states.len(), 2);
        // doesn't accept tick 1:
        container.check_for_server_states(100, || vec![(1, 0, 2.0).into()]);
        assert_eq!(container.states.len(), 2);
        // duplicates ignored:
        container.check_for_server_states(100, || vec![(3, 0, 2.0).into(), (3, 0, 2.0).into()]);
        assert_eq!(container.states.len(), 3);
    }

    #[test]
    fn deletes_older_states() {
        let mut container: StateSnapshotContainer<f32> = StateSnapshotContainer::default();
        // gets 2 ticks equally spaced apart
        container.check_for_server_states(100, || vec![(1, 0, 2.0).into()]);
        let pair = container.get_state_snapshot_pair(100);
        assert_matches!(pair, StateSnapshotPair::FirstRenders);
        container.check_for_server_states(120, || vec![(2, 0, 3.0).into()]);
        let pair = container.get_state_snapshot_pair(120);
        // should be interpolating between tick 1 and 2:
        assert_matches!(pair, StateSnapshotPair::Pair(tick1, tick2) if tick1.timestamp == 100 && tick2.timestamp == 120);
        assert_eq!(container.states.len(), 2);
        container.check_for_server_states(140, || vec![(3, 0, 3.0).into()]);
        container.get_state_snapshot_pair(140);
        assert_eq!(container.states.len(), 3);
        container.check_for_server_states(160, || vec![]);
        container.get_state_snapshot_pair(160);
        assert_eq!(container.states.len(), 2);
    }

    #[test]
    fn states_are_at_least_tick_duration_apart() {
        let mut container: StateSnapshotContainer<f32> = StateSnapshotContainer::default();
        // returns 2 states
        container.check_for_server_states(100, || vec![
            (1, 0, 2.0).into(),
            (2, 0, 3.0).into()
        ]);
        assert_eq!(container.states.len(), 2);
        assert_eq!(container.states[0].timestamp, 100);
        assert_eq!(container.states[1].timestamp, 100 + TICK_DURATION_MS);

        // gets another state shortly afterwards
        container.check_for_server_states(110, || vec![
            (3, 0, 4.0).into(),
        ]);
        assert_eq!(container.states.len(), 3);
        assert_eq!(container.states[0].timestamp, 100);
        assert_eq!(container.states[1].timestamp, 100 + TICK_DURATION_MS);
        // despite it coming in 10ms after the last state. it should be reported to have happened
        // another TICK_DURATION_MS since the prior state
        assert_eq!(container.states[2].timestamp, 100 + TICK_DURATION_MS + TICK_DURATION_MS);
    }

    #[test]
    fn late_states_get_current_timestamp() {
        let mut container: StateSnapshotContainer<f32> = StateSnapshotContainer::default();
        container.check_for_server_states(100, || vec![
            (1, 0, 1.0).into(),
        ]);
        container.check_for_server_states(120, || vec![
            (2, 0, 2.0).into(),
        ]);
        let pair = container.get_state_snapshot_pair(120);
        assert_matches!(pair, StateSnapshotPair::Pair(tick1, tick2) if tick1.timestamp == 100 && tick2.timestamp == 120);
        // tick3 comes late. it should be reported at its timestamp, not an expected timestamp:
        container.check_for_server_states(222, || vec![
            (3, 0, 3.0).into(),
        ]);
        let pair = container.get_state_snapshot_pair(222);
        assert_matches!(pair, StateSnapshotPair::Pair(tick1, tick2) if tick1.timestamp == 120 && tick2.timestamp == 222);
    }

    #[test]
    fn render_timestamp_frozen_if_falling_behind() {
        let mut container: StateSnapshotContainer<f32> = StateSnapshotContainer::default();
        container.check_for_server_states(100, || vec![
            (1, 0, 1.0).into(),
        ]);
        container.check_for_server_states(120, || vec![
            (2, 0, 2.0).into(),
        ]);
        let pair = container.get_state_snapshot_pair(120);
        assert_matches!(pair, StateSnapshotPair::Pair(tick1, tick2) if tick1.timestamp == 100 && tick2.timestamp == 120);
        // now we fall behind and don't get any server states for a while:
        container.check_for_server_states(130, || vec![]);
        let render_timestamp = container.render_timestamp(130);
        assert_eq!(render_timestamp, 110);
        let pair = container.get_state_snapshot_pair(130);
        assert_matches!(pair, StateSnapshotPair::Pair(tick1, tick2) if tick1.timestamp == 100 && tick2.timestamp == 120);
        
        container.check_for_server_states(140, || vec![]);
        let pair = container.get_state_snapshot_pair(140);
        assert_matches!(pair, StateSnapshotPair::Frozen(snapshot) if snapshot.timestamp == 120);
        let render_timestamp = container.render_timestamp(140);
        assert_eq!(render_timestamp, 120);

        container.check_for_server_states(150, || vec![]);
        let pair = container.get_state_snapshot_pair(150);
        assert_matches!(pair, StateSnapshotPair::Frozen(snapshot) if snapshot.timestamp == 120);
        let render_timestamp = container.render_timestamp(150);
        assert_eq!(render_timestamp, 120);

        container.check_for_server_states(250, || vec![]);
        let pair = container.get_state_snapshot_pair(250);
        assert_matches!(pair, StateSnapshotPair::Frozen(snapshot) if snapshot.timestamp == 120);
        let render_timestamp = container.render_timestamp(250);
        assert_eq!(render_timestamp, 120);

        // finally we get a new state from the server. we should immediately be able to start interpolating
        // between the last tick and this new tick:
        container.check_for_server_states(260, || vec![(3, 0, 3.0).into()]);
        let pair = container.get_state_snapshot_pair(260);
        assert_matches!(pair, StateSnapshotPair::Pair(lower, higher) if lower.timestamp == 120 && higher.timestamp == 260);
        let render_timestamp = container.render_timestamp(260);
        assert_eq!(render_timestamp, 130);

        container.check_for_server_states(280, || vec![(4, 0, 4.0).into()]);
        let pair = container.get_state_snapshot_pair(280);
        assert_matches!(pair, StateSnapshotPair::Pair(lower, higher) if lower.timestamp == 120 && higher.timestamp == 260);
        let render_timestamp = container.render_timestamp(280);
        assert_eq!(render_timestamp, 150);

        // back to a "normal" spacing between ticks, but still rendering far in the past
        // because render_timestamp is monatonically increasing
        container.check_for_server_states(390, || vec![(5, 0, 5.0).into()]);
        let pair = container.get_state_snapshot_pair(390);
        assert_matches!(pair, StateSnapshotPair::Pair(lower, higher) if lower.timestamp == 260 && higher.timestamp == 280);
        let render_timestamp = container.render_timestamp(390);
        assert_eq!(render_timestamp, 260);
    }
}
