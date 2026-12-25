//! Case name and data preview from a message's `Debug` output.

use std::fmt::{self, Debug, Write};

const PREVIEW_MAX: usize = 200;
const RAW_MAX: usize = 600;

/// Stops formatting once full, so a message holding a whole frame stays cheap to describe.
struct Limited {
    s: String,
    full: bool,
}

impl Write for Limited {
    fn write_str(&mut self, x: &str) -> fmt::Result {
        let room = RAW_MAX - self.s.len();
        if x.len() <= room {
            self.s.push_str(x);
            return Ok(());
        }
        let cut = (0..=room).rev().find(|i| x.is_char_boundary(*i)).unwrap_or(0);
        self.s.push_str(&x[..cut]);
        self.full = true;
        Err(fmt::Error)
    }
}

pub(crate) struct Described {
    pub case: String,
    pub data: String,
    pub is_call: bool,
}

/// `i2c::I2cActor<T>` -> `I2cActor`
pub(crate) fn short_type<T>() -> String {
    let n = std::any::type_name::<T>();
    let n = n.split('<').next().unwrap_or(n);
    n.rsplit("::").next().unwrap_or(n).to_string()
}

pub(crate) fn describe<M: Debug>(m: &M) -> Described {
    let mut w = Limited { s: String::new(), full: false };
    let _ = write!(w, "{m:?}");
    let (raw, is_call) = hide_reply_ports(&w.s);
    let end = raw.find(|c: char| !(c.is_alphanumeric() || c == '_')).unwrap_or(raw.len());
    let named = raw.starts_with(|c: char| c.is_alphabetic() || c == '_');
    let (case, rest) = if named { (raw[..end].to_string(), raw[end..].trim()) } else { (short_type::<M>(), raw.trim()) };
    // `Variant(data)` -> `data`
    let inner = if named && !w.full { rest.strip_prefix('(').and_then(|r| r.strip_suffix(')')) } else { None };
    let mut data: String = inner.unwrap_or(rest).to_string();
    let cut = data.char_indices().nth(PREVIEW_MAX).map(|(i, _)| i);
    if let Some(i) = cut {
        data.truncate(i);
    }
    if cut.is_some() || w.full {
        data.push('…');
    }
    Described { case, data, is_call }
}

/// Replace `RpcReplyPort { port: Sender {..}, .. }` with `reply`.
fn hide_reply_ports(s: &str) -> (String, bool) {
    const P: &str = "RpcReplyPort {";
    let (mut out, mut rest, mut found) = (String::new(), s, false);
    while let Some(i) = rest.find(P) {
        found = true;
        out.push_str(&rest[..i]);
        out.push_str("reply");
        let body = &rest[i + P.len()..];
        let mut depth = 1;
        let end = body.char_indices().find_map(|(j, c)| {
            depth += i32::from(c == '{') - i32::from(c == '}');
            (depth == 0).then_some(j + 1)
        });
        rest = &body[end.unwrap_or(body.len())..];
    }
    out.push_str(rest);
    (out, found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    #[allow(dead_code)]
    enum M {
        Tick,
        Write(u8, &'static str),
        Set { reg: u16 },
        Frame(Vec<u8>),
        Get(u8, ractor::RpcReplyPort<String>),
    }

    fn d(m: M) -> (String, String, bool) {
        let x = describe(&m);
        (x.case, x.data, x.is_call)
    }

    #[test]
    fn names_and_data() {
        assert_eq!(d(M::Tick), ("Tick".into(), "".into(), false));
        assert_eq!(d(M::Write(144, "gain")), ("Write".into(), "144, \"gain\"".into(), false));
        assert_eq!(d(M::Set { reg: 46 }), ("Set".into(), "{ reg: 46 }".into(), false));
        let (tx, _rx) = ractor::concurrency::oneshot();
        assert_eq!(d(M::Get(3, tx.into())), ("Get".into(), "3, reply".into(), true));
        assert_eq!(describe(&7u32).case, "u32");
    }

    #[test]
    fn huge_message_is_cut_early() {
        let m = M::Frame(vec![7; 50_000_000]);
        let t = std::time::Instant::now();
        let (case, data, _) = d(m);
        assert_eq!(case, "Frame");
        assert_eq!(data.chars().count(), PREVIEW_MAX + 1);
        assert!(t.elapsed().as_millis() < 500);
    }

    #[test]
    fn cut_respects_utf8() {
        let x = describe(&"°".repeat(2000));
        assert!(x.data.ends_with('…'));
    }
}
