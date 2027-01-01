//! What a region looked like at one moment, for people and tools that want to know why messages
//! don't arrive. [`RegionStatus::read`] only looks.

use std::fmt::Write;
use std::io;

pub use crate::Core::region::Liveness;
use crate::Core::region::{snapshot, RegionName};
use crate::MPMC::Buffer::layout::{MAX_CHANNELS, MAX_CLAIM_CELLS, MAX_PROCESSES};

#[derive(Clone, Debug)]
pub struct RegionStatus {
    pub region: String,
    pub layout_version: u32,
    pub size: usize,
    /// `None` if a damaged channel makes it impossible to tell.
    pub used: Option<usize>,
    /// The store for large messages, or why it can't be read.
    pub store: Result<StoreStatus, String>,
    /// Entries of the shared table that threads use for sending and receiving.
    pub threads: usize,
    /// Includes those that died and that nobody has cleaned up after yet.
    pub processes: Vec<ProcessStatus>,
    pub channels: Vec<ChannelReport>,
}

#[derive(Clone, Debug)]
pub struct StoreStatus {
    pub chunks: u32,
    pub max_chunks: Option<u32>,
    pub chunk_size: usize,
    /// Message bytes written to the chunks that exist now. Includes received messages, until
    /// their whole chunk is freed.
    pub used: u64,
}

#[derive(Clone, Debug)]
pub struct ProcessStatus {
    /// As the process saw itself. It can be wrong in another container.
    pub pid: u32,
    pub started_at_ms: u64,
    pub liveness: Liveness,
    pub sends_to: Vec<u32>,
    pub receives_from: Vec<u32>,
}

#[derive(Clone, Debug)]
pub struct ChannelReport {
    pub number: u32,
    pub name: Option<String>,
    pub state: ChannelState,
}

#[derive(Clone, Debug)]
pub enum ChannelState {
    Usable(ChannelUse),
    /// Its process died while growing it. The next program that opens the region finishes that.
    Interrupted,
    /// Something wrote over its memory.
    Damaged,
}

#[derive(Clone, Debug)]
pub struct ChannelUse {
    pub capacity: usize,
    pub waiting: u64,
    /// Of `waiting`, how many are from before the channel last grew.
    pub waiting_from_before_growth: u64,
    /// Since the channel was created. Includes those that are being sent.
    pub sent: u64,
    pub lost: u64,
    pub corrupt: u64,
}

impl ChannelUse {
    /// Whether a sender has to wait now.
    pub fn is_full(&self) -> bool {
        self.waiting.saturating_sub(self.waiting_from_before_growth) >= self.capacity as u64
    }
}

impl RegionStatus {
    /// Look at a region without opening it: creates nothing, repairs nothing, and doesn't count as
    /// a program that uses the region. So it also works if the region's tables are full.
    ///
    /// Needs `admin.lock` for a moment, as opening a channel does.
    pub fn read(name: &RegionName) -> io::Result<Self> {
        snapshot::read(name)
    }

    /// PIDs of the processes that may be alive and for which `uses` is true.
    fn pids(&self, uses: impl Fn(&ProcessStatus) -> bool) -> Vec<u32> {
        let users = self.processes.iter().filter(|p| p.liveness != Liveness::Dead && uses(p));
        users.map(|process| process.pid).collect()
    }

    pub fn senders(&self, channel: u32) -> Vec<u32> {
        self.pids(|process| process.sends_to.contains(&channel))
    }

    pub fn receivers(&self, channel: u32) -> Vec<u32> {
        self.pids(|process| process.receives_from.contains(&channel))
    }

    /// The fields are documented at `dmxp_status_json` in `include/dmxp.h`.
    pub fn to_json(&self) -> String {
        let (store, store_error) = match &self.store {
            Ok(store) => (store.to_json(), "null".into()),
            Err(why) => ("null".into(), text(why)),
        };
        let limit = |used: usize, max: usize| object(&[("used", number(used)), ("max", number(max))]);
        object(&[
            ("region", text(&self.region)),
            ("layout_version", number(self.layout_version)),
            ("size_bytes", number(self.size)),
            ("used_bytes", optional(self.used, number)),
            ("store", store),
            ("store_error", store_error),
            (
                "limits",
                object(&[
                    ("processes", limit(self.processes.len(), MAX_PROCESSES)),
                    ("threads", limit(self.threads, MAX_CLAIM_CELLS)),
                    ("channels", limit(self.channels.len(), MAX_CHANNELS)),
                ]),
            ),
            ("processes", array(&self.processes, ProcessStatus::to_json)),
            ("channels", array(&self.channels, |channel| self.channel_json(channel))),
        ])
    }

    fn channel_json(&self, channel: &ChannelReport) -> String {
        let (state, counts) = match &channel.state {
            ChannelState::Usable(counts) => ("ok", Some(counts)),
            ChannelState::Interrupted => ("interrupted", None),
            ChannelState::Damaged => ("damaged", None),
        };
        let count = |field: fn(&ChannelUse) -> u64| optional(counts.map(field), number);
        object(&[
            ("number", number(channel.number)),
            ("name", optional(channel.name.as_deref(), text)),
            ("state", text(state)),
            ("capacity", count(|counts| counts.capacity as u64)),
            ("full", optional(counts.map(ChannelUse::is_full), number)),
            ("waiting", count(|counts| counts.waiting)),
            ("waiting_from_before_growth", count(|counts| counts.waiting_from_before_growth)),
            ("sent", count(|counts| counts.sent)),
            ("lost", count(|counts| counts.lost)),
            ("corrupt", count(|counts| counts.corrupt)),
            ("senders", numbers(&self.senders(channel.number))),
            ("receivers", numbers(&self.receivers(channel.number))),
        ])
    }
}

impl StoreStatus {
    fn to_json(&self) -> String {
        object(&[
            ("chunks", number(self.chunks)),
            ("max_chunks", optional(self.max_chunks, number)),
            ("chunk_bytes", number(self.chunk_size)),
            ("used_bytes", number(self.used)),
        ])
    }
}

impl ProcessStatus {
    fn to_json(&self) -> String {
        let state = match self.liveness {
            Liveness::Alive => "alive",
            Liveness::Dead => "dead",
            Liveness::Unknown => "unknown",
        };
        object(&[
            ("pid", number(self.pid)),
            ("state", text(state)),
            ("started_at_ms", number(self.started_at_ms)),
            ("sends_to", numbers(&self.sends_to)),
            ("receives_from", numbers(&self.receives_from)),
        ])
    }
}

/// A number or a boolean.
fn number(value: impl ToString) -> String {
    value.to_string()
}

fn optional<T>(value: Option<T>, to_json: impl Fn(T) -> String) -> String {
    value.map_or_else(|| "null".into(), to_json)
}

fn text(value: &str) -> String {
    let mut json = String::from('"');
    for c in value.chars() {
        match c {
            '"' | '\\' => json.extend(['\\', c]),
            // Writing to a string can't fail.
            c if c.is_control() => drop(write!(json, "\\u{:04x}", c as u32)),
            c => json.push(c),
        }
    }
    json.push('"');
    json
}

fn array<T>(items: &[T], to_json: impl Fn(&T) -> String) -> String {
    let items: Vec<String> = items.iter().map(to_json).collect();
    format!("[{}]", items.join(","))
}

fn numbers(items: &[u32]) -> String {
    array(items, |item| number(item))
}

fn object(fields: &[(&str, String)]) -> String {
    let fields: Vec<String> = fields.iter().map(|(name, json)| format!("\"{name}\":{json}")).collect();
    format!("{{{}}}", fields.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_text_can_be_in_json() {
        assert_eq!(text("a\"b\\c é日😀"), "\"a\\\"b\\\\c é日😀\"");
        assert_eq!(text("\n\0\u{7f}\u{85}"), r#""\u000a\u0000\u007f\u0085""#);
    }

    #[test]
    fn a_channel_is_full_when_its_newest_ring_is() {
        let counts = |waiting, waiting_from_before_growth| ChannelUse {
            capacity: 8,
            waiting,
            waiting_from_before_growth,
            sent: 20,
            lost: 0,
            corrupt: 0,
        };
        assert!(!counts(7, 0).is_full());
        assert!(counts(8, 0).is_full());
        assert!(!counts(8, 4).is_full());
        assert!(counts(12, 4).is_full());
    }
}
