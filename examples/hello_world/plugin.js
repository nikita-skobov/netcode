function number_as_be_u8array(num) {
  return new Uint8Array([
    (num >> 24) & 0xff,
    (num >> 16) & 0xff,
    (num >> 8) & 0xff,
    num & 0xff,
  ]);
}

register_plugin = function (importObject) {
    let ws;
    let wsErr = '';
    let messages = new Uint8Array(0);
    importObject.env.js_timestamp = function () {
        return BigInt(+ new Date());
    }

    importObject.env.js_log = function (log_type, ptr, len) {
        const view = new Uint8Array(
            wasm_memory.buffer,
            ptr,
            len
        );
        const decoder = new TextDecoder("utf-8");
        const log = decoder.decode(view);
        switch (log_type) {
            case 4: {
                console.error(log);
                return;
            }
            case 3: {
                console.warn(log);
                return;
            }
            case 2: {
                console.info(log);
                return;
            }
            case 1: {
                console.debug(log);
                return;
            }
            default:
                console.trace(log);
        }
    }

    importObject.env.js_connect = function (ptr, len) {
        if (ws) {
            console.warn("already have websocket connection. dropping connect request");
            return
        }
        const view = new Uint8Array(
            wasm_memory.buffer,
            ptr,
            len
        );
        const decoder = new TextDecoder("utf-8");
        const url = decoder.decode(view);
        const localWs = new WebSocket(url);
        localWs.binaryType = "arraybuffer";
        localWs.onopen = function() {
            console.log('successfully connected');
            ws = localWs;
        }
        localWs.onerror = function(err) {
            console.error('got error from websocket connection', err);
            wsErr = `got error from websocket connection: ${err}`;
            ws = undefined;
        }
        localWs.onclose = function() {
            // only consider a close event to be a 'true' close event
            // if we had a websocket connection, otherwise it can be
            // the initial connection failing and then 'closing'
            // in which case we dont want to override the true error
            if (ws) {
                console.warn('websocket closed');
                wsErr = 'websocket connection was closed';
                ws = undefined;
            }
        }
        localWs.onmessage = function(msg) {
            const pastBuffer = messages;
            const msgData = new Uint8Array(msg.data);
            // we store 4 byte header containing length of the subsequent message:
            const newBuffer = new Uint8Array(pastBuffer.length + 4 + msgData.byteLength);
            const lenAsBuf = number_as_be_u8array(msgData.byteLength);
            // create a new buffer with the existing buffer at the beginning:
            newBuffer.set(pastBuffer, 0);
            // the header of the message's length:
            newBuffer.set(lenAsBuf, pastBuffer.length);
            // and finally the message:
            newBuffer.set(msgData, pastBuffer.length + 4);
            messages = newBuffer;
        }
    }

    importObject.env.js_ws_msg = function (ptr, len) {
        const view = new Uint8Array(
            wasm_memory.buffer,
            ptr,
            len
        );
        if (ws) {
            ws.send(view);
        }
    }

    importObject.env.js_ws_consume_msgs = function () {
        // consume the current array, resetting messages to empty
        // and then send to wasm:
        const batch = messages;
        messages = new Uint8Array(0);
        const ptr = wasm_exports.alloc(batch.length);
        new Uint8Array(window.wasm_memory.buffer, ptr, batch.length).set(batch);
        return (BigInt(batch.length) << 32n) | BigInt(ptr);
    };
}

miniquad_add_plugin({register_plugin});
