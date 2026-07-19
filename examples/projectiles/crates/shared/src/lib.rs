use std::sync::atomic::{AtomicU32, Ordering};

use multiplayergameserverlib::{Action, ClientConnection, NetAction, NetClientContext, NetId, NetObject, NetServerContext, NetState, TickContext, interpolate_collection, lerp};
use serde::{Deserialize, Serialize};

static COUNTER: AtomicU32 = AtomicU32::new(0);

pub const INITIAL_PROJECTILE_VELOCITY: f32 = 300.0;

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct Player {
    pub id: u32,
    pub x: f32,
    pub y: f32,
}

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
pub struct Projectile {
    pub id: u32,
    pub x: f32,
    pub y: f32,
    pub angle: f32,
    pub velocity: f32,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum UserAction {
    MoveBy(f32, f32),
    LaunchProjectile { p: Projectile },
}

impl NetAction for UserAction {
    type ServerContext = MyServerCtx;

    fn handle_message<'a>(
        _ctx: &mut Self::ServerContext,
        tick_context: TickContext<'a, <Self::ServerContext as NetServerContext>::State>,
        message: multiplayergameserverlib::ClientMessage<<Self::ServerContext as NetServerContext>::ClientID, Self>
    ) {
        let TickContext { state, server_tick, .. } = tick_context;
        let id = message.id;
        let earliest_snapshot_tick = tick_context.state_snapshots.first().map(|x| x.tick).unwrap_or(server_tick);
        // don't allow clients to send ticks too far in the past:
        let message_tick = message.message.tick.max(earliest_snapshot_tick);
        match message.message.user_action {
            UserAction::MoveBy(x, y) => {
                if let Some(player) = state.players.iter_mut().find(|x| x.id == id) {
                    player.x += x;
                    player.y += y;
                }
            }
            UserAction::LaunchProjectile { mut p } => {
                // rules for projectiles:
                // user can only have 1 projectile launched at a time
                // user can only launch projectiles with their client id
                // projectile's velocity must be the initial velocity
                if let Some(player) = state.players.iter().find(|x| x.id == id) {
                    if p.velocity != INITIAL_PROJECTILE_VELOCITY {
                        return;
                    }
                    // id of projectile must match id of user
                    if p.id != id {
                        return;
                    }
                    let dist = euclidean_distance((p.x, p.y), (player.x, player.y));
                    if dist > 10.0 {
                        return;
                    }
                    // cant have existing projectile flying with same id
                    if state.projectiles.iter().find(|x| x.id == id).is_some() {
                        return;
                    }
                    // lag compensation. advance the projectile by diff_ticks
                    let diff_ticks = server_tick.saturating_sub(message_tick);
                    for _ in 0..diff_ticks {
                        advance_projectile(&mut p, Self::ServerContext::TICK_DURATION_MS);
                    }
                    state.projectiles.push(p);
                }
            }
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize, Debug)]
pub struct MyState {
    pub players: Vec<Player>,
    pub projectiles: Vec<Projectile>,
}

#[derive(Debug)]
pub struct LocalState {
    pub user: Player,
    pub local_projectile: Option<Projectile>,
}

pub struct MyContext {
    pub tick_duration_ms: u64,
}

impl NetObject for Player {
    fn interpolate(&self, higher: &Self, t: f32) -> Self {
        Self {
            id: higher.id,
            x: lerp(self.x, higher.x, t),
            y: lerp(self.y, higher.y, t)
        }
    }
}

impl NetObject for Projectile {
    fn interpolate(&self, higher: &Self, t: f32) -> Self {
        Self {
            id: higher.id,
            x: lerp(self.x, higher.x, t),
            y: lerp(self.y, higher.y, t),
            // ASSUMPTION: projectiles always fly in a straight line. never curves
            angle: higher.angle,
            // doesn't matter for client-side code. velocity is determined by the server
            velocity: higher.velocity,
        }
    }
}

impl NetId for Player {
    type Id = u32;

    fn id(&self) -> Self::Id {
        self.id
    }
}

impl NetId for Projectile {
    type Id = u32;

    fn id(&self) -> Self::Id {
        self.id
    }
}


pub struct MyServerCtx {}

impl NetServerContext for MyServerCtx {
    type ConnectionContext = ();
    type ClientID = u32;
    type Message = UserAction;
    type State = MyState;

    fn before_process_tick(&mut self, _tick: u64, state: &mut Self::State) {
        // advance projectiles, removing any that have "fallen" to the ground (velocity close to 0)
        // this must happen before we process the batch because we don't want projectiles to advance
        // on the same tick they were spawned
        state.projectiles.retain_mut(|projectile| {
            if projectile.velocity < 5.0 {
                return false;
            }
            advance_projectile(projectile, Self::TICK_DURATION_MS);
            true
        });
    }

    fn get_connection_context(&self) -> Self::ConnectionContext {
        ()
    }

    fn get_initial_state(&mut self) -> Self::State {
        MyState::default()
    }

    fn on_client_connect(&mut self, state: &mut Self::State, id: &Self::ClientID) {
        state.players.push(Player {
            id: *id,
            x: 0.0,
            y: 0.0
        });
    }

    fn on_client_disconnect(&mut self, state: &mut Self::State, id: &Self::ClientID) {
        state.players.retain(|p| p.id != *id);
    }

    fn client_can_connect(_ctx: Self::ConnectionContext, connection_info: ClientConnection) -> impl Future<Output = Result<Self::ClientID, String>> + Send {
        should_client_connect(connection_info)
    }
}


impl NetClientContext for MyContext {
    type ReconciledState = LocalState;
    type InterpolatedState = MyState;
    type UserAction = UserAction;
    type ClientID = u32;

    fn on_connect(&mut self, _client_id: &Self::ClientID, tick_duration_ms: u64) {
        self.tick_duration_ms = tick_duration_ms;
    }

    fn split_reconciled_state(&mut self, id: u32, state_snapshot: &Self::InterpolatedState) -> (Self::InterpolatedState, Self::ReconciledState) {
        let mut interpolated_state = state_snapshot.clone();
        let user_index = interpolated_state.players.iter().position(|x| x.id == id).unwrap();
        let user = interpolated_state.players.remove(user_index);
        // must remove any projectiles from the server state that we are already representing locally
        // ie: remove any projectiles with our id:
        interpolated_state.projectiles.retain(|p| p.id != id);
        let reconciled_state = LocalState {
            user,
            local_projectile: None,
        };
        (interpolated_state, reconciled_state)
    }

    // NOTE: here we implement the default method because we need the projectile actions
    // to persist for as long as the projectile is flying
    fn should_remove_action(&mut self, _client_id: Self::ClientID, current_timestamp: u64, action: &Action<Self::UserAction>, last_seq_ack: u32) -> bool {
        match &action.user_action {
            UserAction::MoveBy(_, _) => action.seq <= last_seq_ack,
            UserAction::LaunchProjectile { p } => {
                let elapsed_ms = current_timestamp.saturating_sub(action.timestamp);
                let predicted_p = projectile_at_time(p, elapsed_ms, self.tick_duration_ms);
                predicted_p.velocity < 5.0
            }
        }
    }

    fn reconcile_action(&mut self, _id: u32, current_timestamp: u64, reconciled_state: &mut Self::ReconciledState, action: &mut Action<Self::UserAction>) {
        match &mut action.user_action {
            UserAction::MoveBy(x, y) => {
                reconciled_state.user.x += *x;
                reconciled_state.user.y += *y;
            },
            UserAction::LaunchProjectile { p } => {
                let elapsed_ms = current_timestamp.saturating_sub(action.timestamp);
                // we calculate the projectile's predicted location locally only, and base it off of when it was launched
                let predicted_p = projectile_at_time(p, elapsed_ms, self.tick_duration_ms);
                reconciled_state.local_projectile = Some(predicted_p);
            }
        }
    }
}

impl NetState for MyState {
    fn interpolate(&self, higher: &Self, t: f32) -> Self {
        Self {
            players: interpolate_collection(&self.players, &higher.players, t),
            projectiles: interpolate_collection(&self.projectiles, &higher.projectiles, t)
        }
    }
}

/// advance by some time in milliseconds. the server will call this with TICK_DURATION_MS
pub fn advance_projectile(
    projectile: &mut Projectile,
    dt_ms: u64,
) {
    let dt_secs = dt_ms as f32 / 1000.0;

    let x = projectile.x + projectile.velocity * dt_secs * projectile.angle.cos();
    let y =  projectile.y + projectile.velocity * dt_secs * projectile.angle.sin();
    projectile.x = x;
    projectile.y = y;
    // decays 70% every second:
    projectile.velocity *= 0.3f32.powf(dt_secs);
}

/// called by the client to simulate where a projectile will be at a given time
pub fn projectile_at_time(initial: &Projectile, mut t: u64, tick_duration_ms: u64) -> Projectile {
    let mut simulated = initial.clone();
    while t > 0 {
        advance_projectile(&mut simulated, tick_duration_ms);
        t = t.saturating_sub(tick_duration_ms);
    }
    simulated
}

pub fn next_id() -> u32 {
    COUNTER.fetch_add(1, Ordering::Relaxed)
}

async fn should_client_connect(_connection: ClientConnection) -> Result<u32, String> {
    let id = next_id();
    Ok(id)
}

fn euclidean_distance(a: (f32, f32), b: (f32, f32)) -> f32 {
    let dx = b.0 - a.0;
    let dy = b.1 - a.1;
    (dx * dx + dy * dy).sqrt()
}
