//! What the app sends to the Debug Server: one JSON [`DebugEvent`] per line over TCP.

use serde::{Deserialize, Serialize};
use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Default Debug Server TCP port.
pub const DEFAULT_PORT: u16 = 5401;

static T0: OnceLock<Instant> = OnceLock::new();

/// Seconds since debugging started in this process ("Count (sec)").
pub fn rel_secs() -> f64 {
    T0.get_or_init(Instant::now).elapsed().as_secs_f64()
}

pub fn epoch_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// `YYYY-MM-DD HH:MM:SS.mmm` (UTC) for a Unix-ms timestamp.
pub fn fmt_utc(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let (days, sod) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:03}", sod / 3600, (sod % 3600) / 60, sod % 60, ms % 1000)
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorState {
    /// `pre_start` / `post_start`.
    Starting,
    Running,
    /// Stopping gracefully: `post_stop` is running.
    Stopping,
    /// Stopped gracefully.
    Stopped,
    /// A callback returned an error or panicked (ractor's `ActorFailed`).
    Failed,
    /// Killed: ended without `post_stop`.
    Killed,
}

impl ActorState {
    pub fn is_final(self) -> bool {
        matches!(self, ActorState::Stopped | ActorState::Failed | ActorState::Killed)
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogKind {
    /// A handled message (or supervision event / lifecycle callback).
    Message,
    /// A callback failed or panicked, or `ractor_debug::error` was called.
    Error,
    /// A `ractor_debug::debug` note.
    User,
}

/// How a message reached the actor.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Via {
    Cast,
    /// The message carries an `RpcReplyPort`.
    Call,
    Supervision,
    /// `pre_start` / `post_stop`.
    Lifecycle,
}

/// One Message Log row.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct LogRecord {
    pub kind: LogKind,
    pub via: Via,
    pub epoch_ms: u64,
    /// When it was sent if that is known, otherwise when handling began.
    pub count_sec: f64,
    pub enq_actor: String,
    pub enq_case: String,
    pub deq_actor: String,
    pub deq_case: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    /// Shortened `{:?}` of the message contents.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub data: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    /// Time in the mailbox. Only known for sends that record their send time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<f64>,
}

/// One Application Manager row.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ActorInfo {
    pub id: u64,
    pub parent: Option<u64>,
    pub alias: String,
    /// The Rust type that implements the actor.
    #[serde(default)]
    pub actor_type: String,
    pub state: ActorState,
    pub handled: u64,
    pub errors: u64,
    pub last_case: String,
    /// How long the case in `last_case` has been running, if it still is.
    #[serde(default)]
    pub busy_ms: Option<f64>,
    pub started_ms: u64,
    #[serde(default)]
    pub stopped_ms: Option<u64>,
}

fn ractor_client() -> String {
    "ractor-debug".into()
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DebugEvent {
    Hello {
        app: String,
        host: String,
        pid: u32,
        version: String,
        /// The library that sends: `ractor-debug` or `asio-debug` (C++).
        #[serde(default = "ractor_client")]
        client: String,
    },
    ActorStarted {
        id: u64,
        parent: Option<u64>,
        alias: String,
        #[serde(default)]
        actor_type: String,
        epoch_ms: u64,
        count_sec: f64,
    },
    ActorState { id: u64, state: ActorState, epoch_ms: u64, count_sec: f64 },
    Log(LogRecord),
    Status { actors: Vec<ActorInfo>, dropped_events: u64 },
}

#[cfg(test)]
mod tests {
    #[test]
    fn utc_format() {
        assert_eq!(super::fmt_utc(0), "1970-01-01 00:00:00.000");
        assert_eq!(super::fmt_utc(1_797_638_400_123), "2026-12-19 00:00:00.123");
    }
}
