use serde::de::DeserializeOwned;
use log::error;
use log::{Level, Metadata, Record};


use crate::{ServerWsMessage, deser_from_bytes};

#[link(wasm_import_module = "env")]
unsafe extern "C" {
  unsafe fn js_connect(ptr: *const u8, len: usize);
  unsafe fn js_ws_msg(ptr: *const u8, len: usize);
  unsafe fn js_ws_consume_msgs() -> u64;
  unsafe fn js_timestamp() -> u64;
  /// 0 for trace. 1 for debug. 2 for info. 3 for warn. 4 for error
  unsafe fn js_log(log_type: u32, ptr: *const u8, len: usize);
}

#[unsafe(no_mangle)]
pub extern "C" fn alloc(len: usize) -> *mut u8 {
    let mut buf = Vec::<u8>::with_capacity(len);
    let ptr = buf.as_mut_ptr();
    std::mem::forget(buf);
    ptr
}

#[unsafe(no_mangle)]
pub extern "C" fn dealloc(ptr: *mut u8, len: usize) {
    unsafe {
        drop(Vec::from_raw_parts(ptr, 0, len));
    }
}

pub fn connect(url: &str) {
    unsafe { js_connect(url.as_ptr(), url.len()) }
}

pub fn get_current_timestamp() -> u64 {
    unsafe { js_timestamp() }
}

pub fn ws_msg(msg: Vec<u8>) {
    unsafe {
        js_ws_msg(msg.as_ptr(), msg.len());
    }
}

pub fn ws_consume_msgs<T: DeserializeOwned>() -> Vec<ServerWsMessage<u32, T>> {
    let packed = unsafe { js_ws_consume_msgs() };
    let ptr = (packed & 0xffff_ffff) as u32 as usize;
    let len = (packed >> 32) as u32 as usize;
    let data = unsafe { Vec::from_raw_parts(ptr as *mut u8, len, len) };
    get_messages_from_vec(data, deser_from_bytes)
}

// corresponds to how messages are queued in javascript before crossing FFI into wasm:
// each websocket message is appended to a u8 array buffer with a 4 byte header representing how long that specific message was
fn get_messages_from_vec<T>(messages: Vec<u8>, mut convert_cb: impl FnMut(&[u8]) -> Result<T, String>) -> Vec<T> {
    // read 4 bytes containing the length of the next message,
    // then read the next message, and repeat until all messages were read
    let mut out = vec![];
    let mut i = 0;
    if messages.len() == 0 {
        return out;
    }
    loop {
        let header = match messages.get(i..i+4) {
            Some(x) => unsafe {
                // SAFETY: x is guaranteed to be length 4 ^
                [*x.get_unchecked(0), *x.get_unchecked(1), *x.get_unchecked(2), *x.get_unchecked(3)]
            },
            None => {
                error!("invalid message header. expected to read 4 byte header. expected to read up to {}. len {}", i+4, messages.len());
                panic!("invalid message state");
            },
        };
        let message_size = u32::from_be_bytes(header) as usize;
        i = i + 4;
        let msg = match messages.get(i..i+message_size) {
            Some(x) => x.to_vec(),
            None => {
                error!("invalid message size. expected message {} to be {} bytes", out.len(), message_size);
                panic!("invalid message state");
            }
        };
        match convert_cb(&msg) {
            Ok(t) => {
                out.push(t);
            }
            Err(e) => {
                error!("failed to parse server message: {}", e);
            }
        }
        i = i + message_size;
        if i == messages.len() {
            break;
        }
    }
    out
}

/// example usage:
/// ```
/// use multiplayergameserverlib::ws::JsLogger;
/// use log::LevelFilter;
/// static LOGGER: JsLogger = JsLogger;
/// pub fn init_logger() {
///     log::set_logger(&LOGGER).unwrap();
///     log::set_max_level(LevelFilter::Trace);
/// }
/// ```
pub struct JsLogger;

fn get_log_context(record: &Record) -> String {
    match (record.file(), record.line()) {
        (None, None) => String::new(),
        (None, Some(line)) => format!(":{}", line),
        (Some(file), None) => format!("{}", file),
        (Some(file), Some(line)) => format!("{}:{}", file, line),
    }
}

impl log::Log for JsLogger {
    fn enabled(&self, metadata: &Metadata) -> bool {
        metadata.level() <= Level::Trace
    }

    fn log(&self, record: &Record) {
        if !self.enabled(record.metadata()) {
            return;
        }

        unsafe {
            let (log_type, msg) = match record.level() {
                Level::Error => (4, format!("[{} {}] {}", record.target(), get_log_context(record), record.args())),
                Level::Warn => (3, format!("[{}] {}", record.target(), record.args())),
                Level::Info => (2, format!("{}", record.args())),
                Level::Debug => (1, format!("[{} {}] {}", record.target(), get_log_context(record), record.args())),
                Level::Trace => (0, format!("[{} {}] {}", record.target(), get_log_context(record), record.args())),
            };
            js_log(log_type, msg.as_ptr(), msg.len());
        }
    }

    fn flush(&self) {}
}
