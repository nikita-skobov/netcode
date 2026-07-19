#!/usr/bin/env bash

set -e

cargo build -p game --target wasm32-unknown-unknown
cp target/wasm32-unknown-unknown/debug/game.wasm ./
cargo run -p server
