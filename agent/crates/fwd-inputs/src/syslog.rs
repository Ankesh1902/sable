//! Syslog message parsing and stream framing.
//!
//! Two protocol behaviours matter and both are easy to get wrong:
//!
//! * **Parsing** — RFC 5424 has a structured header; RFC 3164 ("classic") has a
//!   loose one. Many devices emit something in between. We parse what is
//!   unambiguous and preserve the whole raw line regardless, so an unparsed
//!   header never loses the message body.
//! * **Framing** — over TCP, syslog uses either newline delimiting (the common
//!   case) or RFC 6587 octet counting (`123 <34>Oct 11 ...`). A TCP stream can
//!   split a message across reads, so framing must be incremental. Over UDP the
//!   datagram *is* the message; framing is a no-op and must not be applied.
//!
//! The parsed header is returned as structured fields, but the forwarder still
//! ships the complete line: extraction is the indexer's job (invariant I4).

/// Facility/severity decoded from a PRI value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pri {
    pub facility: u8,
    pub severity: u8,
}

impl Pri {
    /// `<165>` → facility 20 (local4), severity 5 (notice).
    #[must_use]
    pub fn parse(n: u32) -> Option<Self> {
        if n > 191 {
            return None;
        }
        Some(Self {
            facility: (n / 8) as u8,
            severity: (n % 8) as u8,
        })
    }
}

/// Fields recovered from a syslog line. All optional: a device that emits junk
/// still yields a message.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyslogMessage {
    pub pri: Option<Pri>,
    /// RFC 5424 version (1) or `None` for classic format.
    pub version: Option<u8>,
    /// Raw timestamp text as it appeared, for the indexer to re-parse.
    pub timestamp: Option<String>,
    pub hostname: Option<String>,
    pub app_name: Option<String>,
    pub proc_id: Option<String>,
    pub msg_id: Option<String>,
    /// The message body, with the header removed.
    pub message: String,
}

/// Parses either RFC 5424 or RFC 3164, preferring 5424 when the version digit
/// is present.
#[must_use]
pub fn parse(line: &str) -> SyslogMessage {
    let (pri, rest) = match split_pri(line) {
        Some(v) => (Some(v.0), v.1),
        None => (None, line),
    };

    if let Some((version, after)) = split_version(rest) {
        if let Some(mut msg) = parse_5424(pri, version, after) {
            msg.pri = pri;
            return msg;
        }
    }
    let classic = parse_3164(pri, rest);
    // Classic syslog always starts with a timestamp. Without one, this is not
    // syslog at all, and running the 3164 heuristic would eat the first word as
    // a hostname. Return the line verbatim so nothing is lost.
    if classic.timestamp.is_none() {
        return SyslogMessage {
            message: line.to_owned(),
            ..SyslogMessage::default()
        };
    }
    classic
}

fn split_pri(line: &str) -> Option<(Pri, &str)> {
    let rest = line.strip_prefix('<')?;
    let close = rest.find('>')?;
    if close == 0 || close > 3 {
        return None;
    }
    let n: u32 = rest[..close].parse().ok()?;
    let pri = Pri::parse(n)?;
    Some((pri, &rest[close + 1..]))
}

fn split_version(rest: &str) -> Option<(u8, &str)> {
    let mut it = rest.splitn(2, ' ');
    let v = it.next()?;
    if v.len() != 1 || !v.as_bytes()[0].is_ascii_digit() {
        return None;
    }
    let version = v.as_bytes()[0] - b'0';
    Some((version, it.next().unwrap_or("")))
}

fn parse_5424(pri: Option<Pri>, version: u8, rest: &str) -> Option<SyslogMessage> {
    let mut parts = rest.splitn(5, ' ');
    let timestamp = parts.next()?;
    let hostname = parts.next()?;
    let app = parts.next()?;
    let proc = parts.next()?;
    let msg_id_and_body = parts.next()?;

    // msg_id is the token before the structured-data blob or the message.
    let (msg_id, body) = match msg_id_and_body.find(' ') {
        Some(i) => (&msg_id_and_body[..i], &msg_id_and_body[i + 1..]),
        None => (msg_id_and_body, ""),
    };

    // "NILVALUE" fields are literal '-' in RFC 5424.
    let nil = |s: &str| -> Option<String> {
        if s == "-" || s.is_empty() {
            None
        } else {
            Some(s.to_owned())
        }
    };

    Some(SyslogMessage {
        pri,
        version: Some(version),
        timestamp: nil(timestamp),
        hostname: nil(hostname),
        app_name: nil(app),
        proc_id: nil(proc),
        msg_id: nil(msg_id),
        message: strip_structured_data(body).to_owned(),
    })
}

/// Structured data (`[id key="val"]...`) precedes the message. It may contain
/// escaped `]` and spaces inside quotes, so a naive `find(']')` is wrong.
fn strip_structured_data(body: &str) -> &str {
    let mut rest = body.trim_start();
    while rest.starts_with('[') {
        let mut in_quote = false;
        let mut escaped = false;
        let mut end = None;
        for (i, c) in rest.char_indices().skip(1) {
            if escaped {
                escaped = false;
                continue;
            }
            match c {
                '\\' if in_quote => escaped = true,
                '"' => in_quote = !in_quote,
                ']' if !in_quote => {
                    end = Some(i);
                    break;
                }
                _ => {}
            }
        }
        match end {
            Some(i) => rest = rest[i + 1..].trim_start(),
            None => return rest, // malformed structured data: keep it all
        }
    }
    rest
}

fn parse_3164(pri: Option<Pri>, rest: &str) -> SyslogMessage {
    // "Mar  1 12:00:00 host app[pid]: message"
    let (timestamp, rest2) = split_timestamp_3164(rest);
    let (hostname, rest3) = match rest2.split_once(' ') {
        Some((h, r)) => (Some(h.to_owned()), r),
        None => (None, rest2),
    };
    // "app[123]:" or "app:"
    let (app_name, proc_id, message) = split_tag(rest3);

    SyslogMessage {
        pri,
        version: None,
        timestamp,
        hostname: hostname.filter(|h| !h.is_empty()),
        app_name,
        proc_id,
        msg_id: None,
        message,
    }
}

fn split_timestamp_3164(s: &str) -> (Option<String>, &str) {
    // Classic timestamp is 15 characters: "Mar  1 12:00:00"
    if s.len() >= 15 {
        let (head, tail) = s.split_at(15);
        let b = head.as_bytes();
        let looks_classic = b[0].is_ascii_alphabetic()
            && b[3] == b' '
            && b[6] == b' '
            && b[9] == b':'
            && b[12] == b':';
        if looks_classic {
            return (Some(head.to_owned()), tail.trim_start());
        }
    }
    (None, s)
}

fn split_tag(s: &str) -> (Option<String>, Option<String>, String) {
    let Some(colon) = s.find(':') else {
        return (None, None, s.to_owned());
    };
    let tag = &s[..colon];
    // A tag is a short token; a colon deep in a message body is prose, not a tag.
    if tag.len() > 64 || tag.contains(' ') {
        return (None, None, s.to_owned());
    }
    let (name, pid) = match (tag.find('['), tag.find(']')) {
        (Some(open), Some(close)) if close > open => {
            (&tag[..open], Some(tag[open + 1..close].to_owned()))
        }
        _ => (tag, None),
    };
    let name = if name.is_empty() {
        None
    } else {
        Some(name.to_owned())
    };
    (name, pid, s[colon + 1..].trim_start().to_owned())
}

/// Framing mode for a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Framing {
    /// One message per line (`\n` or `\r\n`).
    Newline,
    /// RFC 6587 octet counting: `MSG-LEN SP SYSLOG-MSG`.
    OctetCounting,
}

/// Incremental stream framer that auto-detects newline vs octet counting.
#[derive(Debug)]
pub struct StreamFramer {
    buf: Vec<u8>,
    mode: Option<Framing>,
    max_message: usize,
}

impl StreamFramer {
    #[must_use]
    pub fn new(max_message: usize) -> Self {
        Self {
            buf: Vec::new(),
            mode: None,
            max_message: max_message.max(1024),
        }
    }

    /// Pushes bytes, returning every complete message now available.
    pub fn push(&mut self, data: &[u8]) -> Vec<Vec<u8>> {
        self.buf.extend_from_slice(data);
        let mut out = Vec::new();

        loop {
            if self.mode.is_none() {
                self.mode = Some(detect_mode(&self.buf));
            }
            let mode = self.mode.expect("mode set above");

            let consumed = match mode {
                Framing::Newline => match self.buf.iter().position(|&b| b == b'\n') {
                    Some(i) => {
                        let mut msg = self.buf[..i].to_vec();
                        if msg.last() == Some(&b'\r') {
                            msg.pop();
                        }
                        out.push(msg);
                        i + 1
                    }
                    None => break,
                },
                Framing::OctetCounting => match parse_octet_count(&self.buf) {
                    Some((len, header_len)) if self.buf.len() >= header_len + len => {
                        out.push(self.buf[header_len..header_len + len].to_vec());
                        header_len + len
                    }
                    _ => break,
                },
            };
            self.buf.drain(..consumed);

            // Guard against a peer that never terminates a frame.
            if self.buf.len() > self.max_message {
                out.push(std::mem::take(&mut self.buf));
            }
        }

        if self.buf.len() > self.max_message {
            out.push(std::mem::take(&mut self.buf));
        }
        out
    }

    /// Emits whatever is buffered as a final message (connection close).
    pub fn flush(&mut self) -> Option<Vec<u8>> {
        if self.buf.is_empty() {
            return None;
        }
        Some(std::mem::take(&mut self.buf))
    }

    #[must_use]
    pub fn detected(&self) -> Option<Framing> {
        self.mode
    }
}

/// RFC 6587 starts with a length then a space: `<34>Oct 11 ...` does not, while
/// `123 <34>...` does. Ambiguity is resolved by requiring the token to be all
/// digits and followed by exactly one space.
fn detect_mode(buf: &[u8]) -> Framing {
    let limit = buf.len().min(8);
    let head = &buf[..limit];
    if let Some(space) = head.iter().position(|&b| b == b' ') {
        let token = &head[..space];
        if !token.is_empty() && token.iter().all(u8::is_ascii_digit) {
            // A classic syslog line never starts with digits, so this is
            // octet counting.
            return Framing::OctetCounting;
        }
    }
    Framing::Newline
}

fn parse_octet_count(buf: &[u8]) -> Option<(usize, usize)> {
    let space = buf.iter().position(|&b| b == b' ')?;
    if space == 0 || space > 10 {
        return None;
    }
    let digits = std::str::from_utf8(&buf[..space]).ok()?;
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let len: usize = digits.parse().ok()?;
    Some((len, space + 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rfc5424_with_structured_data() {
        let line = r#"<165>1 2025-03-01T12:00:00.123Z web-01 nginx 4242 ID47 [exampleSDID@32473 iut="3" eventSource="App"] GET / HTTP/1.1 200"#;
        let m = parse(line);
        assert_eq!(
            m.pri,
            Some(Pri {
                facility: 20,
                severity: 5
            })
        );
        assert_eq!(m.version, Some(1));
        assert_eq!(m.hostname.as_deref(), Some("web-01"));
        assert_eq!(m.app_name.as_deref(), Some("nginx"));
        assert_eq!(m.proc_id.as_deref(), Some("4242"));
        assert_eq!(m.msg_id.as_deref(), Some("ID47"));
        assert_eq!(m.message, "GET / HTTP/1.1 200");
    }

    #[test]
    fn structured_data_with_escaped_bracket_is_not_truncated() {
        let line = r#"<14>1 2025-03-01T12:00:00Z h a - - [x k="a\]b"] the message"#;
        assert_eq!(parse(line).message, "the message");
    }

    #[test]
    fn parses_rfc3164() {
        let line = "<34>Mar  1 12:00:00 myhost sshd[1234]: Failed password for root";
        let m = parse(line);
        assert_eq!(
            m.pri,
            Some(Pri {
                facility: 4,
                severity: 2
            })
        );
        assert_eq!(m.version, None);
        assert_eq!(m.timestamp.as_deref(), Some("Mar  1 12:00:00"));
        assert_eq!(m.hostname.as_deref(), Some("myhost"));
        assert_eq!(m.app_name.as_deref(), Some("sshd"));
        assert_eq!(m.proc_id.as_deref(), Some("1234"));
        assert_eq!(m.message, "Failed password for root");
    }

    #[test]
    fn unparseable_line_keeps_its_content() {
        let line = "this device does not speak syslog at all";
        let m = parse(line);
        assert_eq!(m.pri, None);
        assert_eq!(m.message, line);
    }

    #[test]
    fn invalid_pri_is_treated_as_absent_not_fatal() {
        let m = parse("<999>hello");
        assert_eq!(m.pri, None);
        assert!(m.message.contains("hello"));
    }

    #[test]
    fn nil_values_become_none() {
        let line = "<14>1 - - - - - just a message";
        let m = parse(line);
        assert_eq!(m.hostname, None);
        assert_eq!(m.app_name, None);
        assert_eq!(m.message, "just a message");
    }

    #[test]
    fn newline_framing_splits_and_keeps_partial() {
        let mut f = StreamFramer::new(64 * 1024);
        let out = f.push(b"<14>hello\n<14>wor");
        assert_eq!(out, vec![b"<14>hello".to_vec()]);
        let out = f.push(b"ld\n");
        assert_eq!(out, vec![b"<14>world".to_vec()]);
    }

    #[test]
    fn octet_counting_framing() {
        let mut f = StreamFramer::new(64 * 1024);
        let msg = b"<14>hello world";
        let frame = format!("{} {}", msg.len(), std::str::from_utf8(msg).unwrap());
        let second = b"<14>second";
        let mut all = frame.into_bytes();
        all.extend_from_slice(format!("{} ", second.len()).as_bytes());
        all.extend_from_slice(second);

        let out = f.push(&all);
        assert_eq!(out, vec![msg.to_vec(), second.to_vec()]);
        assert_eq!(f.detected(), Some(Framing::OctetCounting));
    }

    #[test]
    fn octet_counting_split_across_reads() {
        let mut f = StreamFramer::new(64 * 1024);
        assert!(f.push(b"10 <14>he").is_empty());
        let out = f.push(b"llo");
        // "10 " + "hello" is only 5 of 10 bytes, so nothing yet.
        assert!(out.is_empty(), "{out:?}");
        let out = f.push(b"12345");
        assert_eq!(out, vec![b"<14>hello1".to_vec()]);
    }

    #[test]
    fn oversized_message_is_flushed_not_buffered_forever() {
        let mut f = StreamFramer::new(2048);
        let out = f.push(&vec![b'a'; 9000]);
        assert!(!out.is_empty());
        let total: usize = out.iter().map(Vec::len).sum::<usize>() + f.buf.len();
        assert_eq!(total, 9000);
    }

    #[test]
    fn crlf_is_stripped() {
        let mut f = StreamFramer::new(4096);
        assert_eq!(f.push(b"<14>a\r\n"), vec![b"<14>a".to_vec()]);
    }
}
