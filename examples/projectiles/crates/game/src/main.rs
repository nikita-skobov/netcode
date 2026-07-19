use log::LevelFilter;
use shared::*;
use macroquad::prelude::*;
use multiplayergameserverlib::{ws::{connect, get_current_timestamp, ws_consume_msgs, ws_msg, JsLogger}, ClientState};

static LOGGER: JsLogger = JsLogger;
pub fn init_logger() {
    log::set_logger(&LOGGER).unwrap();
    log::set_max_level(LevelFilter::Trace);
}

fn angle_between(a: (f32, f32), b: (f32, f32)) -> f32 {
    let dx = b.0 - a.0;
    let dy = b.1 - a.1;
    dy.atan2(dx)
}

fn get_projectile_tip(x1: f32, y1: f32, angle: f32) -> (f32, f32) {
    let projectile_length = 20.0;

    let x2 = x1 + angle.cos() * projectile_length;
    let y2 = y1 + angle.sin() * projectile_length;

    (x2, y2)
}

#[macroquad::main("BasicShapes")]
async fn main() {
    init_logger();
    let mut inputs = vec![];
    connect("ws://localhost:3000/ws");
    let mut client_state: ClientState<MyContext, UserAction, MyState> = ClientState::new(MyContext { tick_duration_ms: 20 });
    let mut last_known_player_pos = (0.0, 0.0);
    let mut has_projectile_flying = false;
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
        if is_mouse_button_pressed(MouseButton::Left) {
            if !has_projectile_flying {
                if let Some(id) = client_state.get_client_id() {
                    let p = Projectile {
                        id: *id,
                        x: last_known_player_pos.0,
                        y: last_known_player_pos.1,
                        angle: angle_between(last_known_player_pos, mouse_position()),
                        velocity: INITIAL_PROJECTILE_VELOCITY,
                    };
                    inputs.push(UserAction::LaunchProjectile { p });
                }
            }
        }
        let current_timestamp = get_current_timestamp();
        let renderable_state = client_state.process_frame(
            current_timestamp,
            &mut inputs,
            |data| ws_msg(data),
            || ws_consume_msgs()
        );
        if let Some(state) = renderable_state {
            has_projectile_flying = state.reconciled.local_projectile.is_some();
            // other players are blue:
            for player in state.interpolated.players.iter() {
                draw_circle(player.x, player.y, 10.0, BLUE);
            }
            // client is green:
            draw_circle(state.reconciled.user.x, state.reconciled.user.y, 10.0, GREEN);
            last_known_player_pos = (state.reconciled.user.x, state.reconciled.user.y);

            // draw projectiles on top
            for other_player_projectile in state.interpolated.projectiles.iter() {
                let (x2, y2) = get_projectile_tip(other_player_projectile.x, other_player_projectile.y, other_player_projectile.angle);
                draw_line(other_player_projectile.x, other_player_projectile.y, x2, y2, 2.0, RED);
            }
            if let Some(my_projectile) = state.reconciled.local_projectile {
                let (x2, y2) = get_projectile_tip(my_projectile.x, my_projectile.y, my_projectile.angle);
                draw_line(my_projectile.x, my_projectile.y, x2, y2, 2.0, RED);
            }
        }
        next_frame().await
    }
}
