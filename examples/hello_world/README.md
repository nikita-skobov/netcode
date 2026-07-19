# hello_world example

this example illustrates the bare minimum configuration needed to use the multiplayergameserverlib library. it simply has players represented as circles moving around without any server authoritative limits/mechanics.
this example (and all other examples) have the following crate structure:

- shared
    - the shared logic and types for your netcode objects. here you define the logic that the library depends on to ensure your objects move and behave as intended for both the local user and remote users. both the server and the game client will need to depend on this shared crate to function properly.
- server
    - the server logic, implemented using axum. here you place your server-side logic for what to do every tick, custom rules etc. this crate must depend on multiplayergameserverlib with the `server` feature enabled which exposes the server module whose main purpose is to expose the `run_netcode` function. this function takes in some callback handlers and returns an axum route handler that will expose a websocket route. that route handler can then be combined with your other routes. in this example it's combined with a simple static file server that simply serves the index.html present in the root of this example's workspace.
- game
    - the game client logic, implemented using [macroquad](https://github.com/not-fl3/macroquad) and compiled to web assembly to run in the browser. this depends on the multiplayergameserverlib with the `ws` feature enabled which exposes the ws module whose main purpose is to provide js/wasm interop code. this is where you put your rendering logic. note that this depends on js/wasm binding code which can be inspected in plugin.js.
