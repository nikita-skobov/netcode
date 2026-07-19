use std::sync::atomic::{AtomicU32, Ordering};

use multiplayergameserverlib::{Action, ClientConnection, ClientMessage, NetAction, NetClientContext, NetId, NetObject, NetServerContext, NetState, TickContext, interpolate_collection, lerp};
use serde::{Deserialize, Serialize};


static COUNTER: AtomicU32 = AtomicU32::new(0);

pub fn next_id() -> u32 {
    COUNTER.fetch_add(1, Ordering::Relaxed)
}

async fn should_client_connect(_connection: ClientConnection) -> Result<u32, String> {
    // TODO: here you can gate connections eg checking ip allow/block lists, etc.
    let id = next_id();
    Ok(id)
}

pub struct MyServerCtx {}

impl NetServerContext for MyServerCtx {
    type ConnectionContext = ();
    type ClientID = u32;
    type Message = UserAction;
    type State = MyState;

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


#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct Player {
    pub id: u32,
    pub x: f32,
    pub y: f32,
}
#[derive(Serialize, Deserialize, Debug)]
pub enum UserAction {
    MoveBy(f32, f32)
}
#[derive(Clone, Default, Serialize, Deserialize, Debug)]
pub struct MyState {
    pub players: Vec<Player>
}
#[derive(Debug)]
pub struct LocalState {
    pub user: Player,
}
pub struct MyContext {}
impl NetAction for UserAction {
    type ServerContext = MyServerCtx;

    fn handle_message<'a>(
        _ctx: &mut Self::ServerContext,
        tick_context: TickContext<'a, <Self::ServerContext as NetServerContext>::State>,
        message: ClientMessage<<Self::ServerContext as NetServerContext>::ClientID, Self>
    ) {
        let TickContext { state, .. } = tick_context;
        let id = message.id;
        match message.message.user_action {
            UserAction::MoveBy(x, y) => {
                if let Some(player) = state.players.iter_mut().find(|x| x.id == id) {
                    player.x += x;
                    player.y += y;
                }
            }
        }
    }    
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
impl NetId for Player {
    type Id = u32;

    fn id(&self) -> Self::Id {
        self.id
    }
}
impl NetClientContext for MyContext {
    type ReconciledState = LocalState;
    type InterpolatedState = MyState;
    type UserAction = UserAction;
    type ClientID = u32;

    fn split_reconciled_state(&mut self, id: u32, state_snapshot: &Self::InterpolatedState) -> (Self::InterpolatedState, Self::ReconciledState) {
        let mut interpolated_state = state_snapshot.clone();
        let user_index = interpolated_state.players.iter().position(|x| x.id == id).unwrap();
        let user = interpolated_state.players.remove(user_index);
        let reconciled_state = LocalState {
            user
        };
        (interpolated_state, reconciled_state)
    }
    
    fn reconcile_action(&mut self, _id: u32, _current_timestamp: u64, reconciled_state: &mut Self::ReconciledState, action: &mut Action<Self::UserAction>) {
        match action.user_action {
            UserAction::MoveBy(x, y) => {
                reconciled_state.user.x += x;
                reconciled_state.user.y += y;
            },
        }
    }
}
impl NetState for MyState {
    fn interpolate(&self, higher: &Self, t: f32) -> Self {
        Self {
            players: interpolate_collection(&self.players, &higher.players, t)
        }
    }
}
