use log::LevelFilter;
use shared::*;
use macroquad::prelude::*;
use multiplayergameserverlib::{ws::{connect, get_current_timestamp, ws_consume_msgs, ws_msg, JsLogger}, ClientState};

static LOGGER: JsLogger = JsLogger;
pub fn init_logger() {
    log::set_logger(&LOGGER).unwrap();
    log::set_max_level(LevelFilter::Trace);
}

#[macroquad::main("BasicShapes")]
async fn main() {
    init_logger();
    let mut inputs = vec![];
    connect("ws://localhost:3000/ws");
    let mut client_state: ClientState<MyContext, UserAction, MyState> = ClientState::new(MyContext { });
    loop {
        clear_background(BLACK);
        if is_key_down(KeyCode::A) {
            inputs.push(UserAction::MoveBy(-1.0, 0.0));
        }
        if is_key_down(KeyCode::D) {
            inputs.push(UserAction::MoveBy(1.0, 0.0));
        }
        if is_key_down(KeyCode::W) {
            inputs.push(UserAction::MoveBy(0.0, -1.0));
        }
        if is_key_down(KeyCode::S) {
            inputs.push(UserAction::MoveBy(0.0, 1.0));
        }
        let current_timestamp = get_current_timestamp();
        let renderable_state = client_state.process_frame(
            current_timestamp,
            &mut inputs,
            |data| ws_msg(data),
            || ws_consume_msgs()
        );
        if let Some(state) = renderable_state {
            // other players are blue:
            for player in state.interpolated.players.iter() {
                draw_circle(player.x, player.y, 10.0, BLUE);
            }
            // client is green:
            draw_circle(state.reconciled.user.x, state.reconciled.user.y, 10.0, GREEN);
        }
        next_frame().await
    }
}
