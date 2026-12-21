//! Usage extraction from upstream responses (JSON and SSE).
//! OWNER: core worker.

use serde_json::Value;

/// Maximum retained SSE line/event buffer size. Beyond this parsing is
/// skipped for the rest of the response while raw bytes still pass through.
pub const MAX_SSE_LINE_BYTES: usize = 1024 * 1024;
/// Maximum retained non-streaming JSON body size. Beyond this usage stays
/// unknown and no further response bytes are accumulated.
pub const MAX_JSON_BODY_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Mode {
    #[default]
    Unknown,
    Json,
    Sse,
}

/// Incremental parser for upstream token usage and completion state.
///
/// Feed raw response bytes via [`UsageParser::feed`] and call
/// [`UsageParser::finish`] when the upstream body ends (or is dropped).
/// Missing usage fields stay `None` (unknown) and are never turned into 0.
#[derive(Debug, Default)]
pub struct UsageParser {
    mode: Mode,
    /// JSON body accumulator, also used as a small prefix buffer before the
    /// format is detected.
    raw: Vec<u8>,
    /// Pending SSE bytes without a complete line yet.
    sse_buf: Vec<u8>,
    event_name: Option<String>,
    data_lines: Vec<String>,
    data_bytes: usize,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_tokens: Option<u64>,
    complete: bool,
    incomplete_terminal: bool,
    saw_error: bool,
    finished: bool,
    json_ok: bool,
    /// Set when a buffer cap was exceeded; parsing stops and usage stays
    /// unknown for the rest of this response.
    overflowed: bool,
}

impl UsageParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed raw bytes as received from upstream. Chunks may split anywhere,
    /// including inside a line or a multi-byte UTF-8 sequence.
    pub fn feed(&mut self, chunk: &[u8]) {
        if chunk.is_empty() || self.finished || self.overflowed {
            return;
        }
        match self.mode {
            Mode::Json => {
                if self.raw.len().saturating_add(chunk.len()) > MAX_JSON_BODY_BYTES {
                    self.overflow_parse();
                    return;
                }
                self.raw.extend_from_slice(chunk);
            }
            Mode::Sse => self.feed_sse(chunk),
            Mode::Unknown => {
                if self.raw.len().saturating_add(chunk.len()) > MAX_JSON_BODY_BYTES {
                    self.overflow_parse();
                    return;
                }
                self.raw.extend_from_slice(chunk);
                let first = self.raw.iter().copied().find(|b| !b.is_ascii_whitespace());
                if let Some(b) = first {
                    if b == b'{' || b == b'[' {
                        self.mode = Mode::Json;
                    } else {
                        self.mode = Mode::Sse;
                        let pending = std::mem::take(&mut self.raw);
                        self.feed_sse(&pending);
                    }
                }
            }
        }
    }

    /// Flush any buffered partial line/body and finalize completion state.
    /// Idempotent.
    pub fn finish(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        if self.overflowed {
            self.complete = false;
            return;
        }
        match self.mode {
            Mode::Unknown => {
                if self.raw.iter().any(|b| !b.is_ascii_whitespace()) {
                    self.mode = Mode::Json;
                    self.finish_json();
                } else {
                    // Empty response body (e.g. 204/error with no body).
                    self.complete = !self.saw_error;
                }
            }
            Mode::Json => self.finish_json(),
            Mode::Sse => {
                if !self.sse_buf.is_empty() {
                    let mut line = std::mem::take(&mut self.sse_buf);
                    if line.last() == Some(&b'\r') {
                        line.pop();
                    }
                    self.process_sse_line(&line);
                }
                self.dispatch_event();
                // For SSE, `complete` is only set by a terminal marker
                // ([DONE], message_stop, response.completed).
            }
        }
    }

    pub fn input_tokens(&self) -> Option<u64> {
        if self.overflowed {
            None
        } else {
            self.input_tokens
        }
    }

    pub fn output_tokens(&self) -> Option<u64> {
        if self.overflowed {
            None
        } else {
            self.output_tokens
        }
    }

    pub fn cache_read_tokens(&self) -> Option<u64> {
        if self.overflowed {
            None
        } else {
            self.cache_read_tokens
        }
    }

    /// True when a terminal completion marker was seen and no stream error or
    /// explicit incomplete terminal occurred.
    pub fn is_complete(&self) -> bool {
        !self.overflowed && self.complete && !self.saw_error && !self.incomplete_terminal
    }

    pub fn has_error(&self) -> bool {
        !self.overflowed && self.saw_error
    }

    /// Fixed short error category for the parser; never upstream-provided text.
    pub fn error_category(&self) -> Option<&'static str> {
        if !self.overflowed && self.saw_error {
            Some("upstream_error")
        } else {
            None
        }
    }

    pub fn is_incomplete(&self) -> bool {
        self.incomplete_terminal
    }

    pub fn overflowed(&self) -> bool {
        self.overflowed
    }

    /// True when a non-streaming JSON body could not be parsed (truncated or
    /// malformed), after finishing.
    pub fn parse_failed(&self) -> bool {
        self.mode == Mode::Json && self.finished && !self.json_ok && !self.overflowed
    }

    fn overflow_parse(&mut self) {
        self.overflowed = true;
        self.mode = Mode::Unknown;
        self.raw = Vec::new();
        self.sse_buf = Vec::new();
        self.event_name = None;
        self.data_lines = Vec::new();
        self.data_bytes = 0;
        self.input_tokens = None;
        self.output_tokens = None;
        self.cache_read_tokens = None;
        self.complete = false;
        self.incomplete_terminal = false;
        self.saw_error = false;
        self.json_ok = false;
    }

    fn finish_json(&mut self) {
        if self.raw.is_empty() {
            self.json_ok = true;
        } else {
            match serde_json::from_slice::<Value>(&self.raw) {
                Ok(value) => {
                    self.json_ok = true;
                    if let Some(usage) = value.get("usage") {
                        self.apply_usage_object(usage);
                    } else if let Some(usage) = value.pointer("/response/usage") {
                        self.apply_usage_object(usage);
                    }
                    let is_error_type = value.get("type").and_then(Value::as_str) == Some("error");
                    let has_error = value.get("error").is_some_and(|err| !err.is_null());
                    if is_error_type || has_error {
                        self.saw_error = true;
                    }
                }
                Err(_) => {
                    self.json_ok = false;
                }
            }
        }
        self.complete = self.json_ok && !self.saw_error;
    }

    fn feed_sse(&mut self, chunk: &[u8]) {
        let mut start = 0usize;
        while start < chunk.len() && !self.overflowed {
            let newline = chunk[start..].iter().position(|&b| b == b'\n');
            let (segment_end, had_newline) = match newline {
                Some(pos) => (start + pos, true),
                None => (chunk.len(), false),
            };
            let segment = &chunk[start..segment_end];
            if self.sse_buf.len().saturating_add(segment.len()) > MAX_SSE_LINE_BYTES {
                self.overflow_parse();
                return;
            }
            self.sse_buf.extend_from_slice(segment);
            if had_newline {
                let mut line = std::mem::take(&mut self.sse_buf);
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                self.process_sse_line(&line);
                start = segment_end + 1;
            } else {
                break;
            }
        }
    }

    fn process_sse_line(&mut self, line: &[u8]) {
        if self.overflowed {
            return;
        }
        if line.is_empty() {
            self.dispatch_event();
            return;
        }
        if line[0] == b':' {
            // SSE comment.
            return;
        }
        let text = String::from_utf8_lossy(line);
        if let Some(rest) = text.strip_prefix("event:") {
            let value = rest.strip_prefix(' ').unwrap_or(rest).trim();
            if !value.is_empty() {
                self.event_name = Some(value.to_string());
            }
            return;
        }
        if let Some(rest) = text.strip_prefix("data:") {
            let value = rest.strip_prefix(' ').unwrap_or(rest);
            let added = value.len() + usize::from(!self.data_lines.is_empty());
            if self.data_bytes.saturating_add(added) > MAX_SSE_LINE_BYTES {
                self.overflow_parse();
                return;
            }
            self.data_bytes += added;
            self.data_lines.push(value.to_string());
        }
        // `id:`, `retry:`, and unknown fields are ignored.
    }

    fn dispatch_event(&mut self) {
        let event = self.event_name.take();
        self.data_bytes = 0;
        if self.data_lines.is_empty() {
            return;
        }
        let data = self.data_lines.join("\n");
        self.data_lines.clear();
        let data = data.trim();
        if data.is_empty() {
            return;
        }
        self.handle_sse_data(event.as_deref(), data);
    }

    fn handle_sse_data(&mut self, event: Option<&str>, data: &str) {
        if data == "[DONE]" {
            self.complete = true;
            return;
        }
        let Ok(value) = serde_json::from_str::<Value>(data) else {
            return;
        };

        let event_lower = event.map(|e| e.to_ascii_lowercase());
        let type_lower = value
            .get("type")
            .and_then(Value::as_str)
            .map(|t| t.to_ascii_lowercase());
        let kind = type_lower.as_deref().or(event_lower.as_deref());

        let top_error = value.get("error").is_some_and(|err| !err.is_null());
        if kind == Some("error") || kind == Some("response.failed") || top_error {
            self.saw_error = true;
        }

        match kind {
            Some("message_start") => {
                let usage = value
                    .get("message")
                    .and_then(|m| m.get("usage"))
                    .or_else(|| value.get("usage"));
                if let Some(usage) = usage {
                    self.apply_anthropic_start_usage(usage);
                }
            }
            Some("message_delta") => {
                let usage = value
                    .get("message")
                    .and_then(|m| m.get("usage"))
                    .or_else(|| value.get("usage"));
                if let Some(usage) = usage {
                    self.apply_anthropic_delta_usage(usage);
                }
            }
            Some("message_stop") => {
                self.complete = true;
            }
            Some("response.completed") => {
                self.complete = true;
                if let Some(usage) = value
                    .pointer("/response/usage")
                    .or_else(|| value.get("usage"))
                {
                    self.apply_usage_object(usage);
                }
            }
            Some("response.incomplete") => {
                self.incomplete_terminal = true;
                if let Some(usage) = value
                    .pointer("/response/usage")
                    .or_else(|| value.get("usage"))
                {
                    self.apply_usage_object(usage);
                }
            }
            _ => {
                if let Some(usage) = value.get("usage") {
                    self.apply_usage_object(usage);
                } else if let Some(usage) = value.pointer("/response/usage") {
                    self.apply_usage_object(usage);
                }
            }
        }
    }

    /// Anthropic reports `input_tokens` EXCLUDING cache reads/creation, while
    /// OpenAI `prompt_tokens`/`input_tokens` INCLUDES cached tokens. Normalize
    /// Anthropic to the inclusive form (input + cache_read + cache_creation) so
    /// compute_cost can subtract cache_read uniformly and bill cache_creation
    /// at the regular input rate.
    fn anthropic_input_total(usage: &Value) -> (Option<u64>, Option<u64>) {
        let base = usage.get("input_tokens").and_then(Value::as_u64);
        let cache_read = usage.get("cache_read_input_tokens").and_then(Value::as_u64);
        let cache_creation = usage
            .get("cache_creation_input_tokens")
            .and_then(Value::as_u64);
        let total = base
            .or_else(|| {
                if cache_read.is_some() || cache_creation.is_some() {
                    Some(0)
                } else {
                    None
                }
            })
            .map(|b| {
                b.saturating_add(cache_read.unwrap_or(0))
                    .saturating_add(cache_creation.unwrap_or(0))
            });
        (total, cache_read)
    }

    /// Anthropic `message_start`: input tokens (inclusive of cache) and
    /// cache_read_input_tokens. Output tokens are taken from `message_delta`.
    fn apply_anthropic_start_usage(&mut self, usage: &Value) {
        let (total, cache_read) = Self::anthropic_input_total(usage);
        if total.is_some() {
            self.input_tokens = total;
        }
        if cache_read.is_some() {
            self.cache_read_tokens = cache_read;
        }
    }

    /// Anthropic `message_delta`: final output tokens (and updated
    /// input/cache fields if the provider includes them).
    fn apply_anthropic_delta_usage(&mut self, usage: &Value) {
        if let Some(n) = usage.get("output_tokens").and_then(Value::as_u64) {
            self.output_tokens = Some(n);
        }
        let has_input = usage.get("input_tokens").is_some()
            || usage.get("cache_read_input_tokens").is_some()
            || usage.get("cache_creation_input_tokens").is_some();
        if has_input {
            let (total, cache_read) = Self::anthropic_input_total(usage);
            if total.is_some() {
                self.input_tokens = total;
            }
            if cache_read.is_some() {
                self.cache_read_tokens = cache_read;
            }
        }
    }

    fn apply_usage_object(&mut self, usage: &Value) {
        if !usage.is_object() {
            return;
        }
        let anthropic_shape = usage.get("cache_read_input_tokens").is_some()
            || usage.get("cache_creation_input_tokens").is_some();
        if anthropic_shape && usage.get("prompt_tokens").is_none() {
            let (total, cache_read) = Self::anthropic_input_total(usage);
            if total.is_some() {
                self.input_tokens = total;
            }
            if cache_read.is_some() {
                self.cache_read_tokens = cache_read;
            }
        } else if let Some(n) = usage
            .get("prompt_tokens")
            .or_else(|| usage.get("input_tokens"))
            .and_then(Value::as_u64)
        {
            self.input_tokens = Some(n);
        }
        if let Some(n) = usage
            .get("completion_tokens")
            .or_else(|| usage.get("output_tokens"))
            .and_then(Value::as_u64)
        {
            self.output_tokens = Some(n);
        }
        let cache = usage
            .pointer("/prompt_tokens_details/cached_tokens")
            .or_else(|| usage.pointer("/input_tokens_details/cached_tokens"))
            .or_else(|| usage.get("cache_read_input_tokens"))
            .or_else(|| usage.get("cache_read_tokens"))
            .and_then(Value::as_u64);
        if let Some(n) = cache {
            self.cache_read_tokens = Some(n);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_openai_chat_json_usage() {
        let body = br#"{"id":"x","usage":{"prompt_tokens":12,"completion_tokens":7,"prompt_tokens_details":{"cached_tokens":3}}}"#;
        let mut p = UsageParser::new();
        for chunk in body.chunks(5) {
            p.feed(chunk);
        }
        p.finish();
        assert_eq!(p.input_tokens(), Some(12));
        assert_eq!(p.output_tokens(), Some(7));
        assert_eq!(p.cache_read_tokens(), Some(3));
        assert!(p.is_complete());
        assert!(!p.has_error());
    }

    #[test]
    fn parses_chat_input_output_aliases() {
        let mut p = UsageParser::new();
        p.feed(br#"{"usage":{"input_tokens":4,"output_tokens":9}}"#);
        p.finish();
        assert_eq!(p.input_tokens(), Some(4));
        assert_eq!(p.output_tokens(), Some(9));
        assert_eq!(p.cache_read_tokens(), None);
    }

    #[test]
    fn missing_usage_is_none_not_zero() {
        let mut p = UsageParser::new();
        p.feed(br#"{"id":"x","choices":[]}"#);
        p.finish();
        assert_eq!(p.input_tokens(), None);
        assert_eq!(p.output_tokens(), None);
        assert_eq!(p.cache_read_tokens(), None);
        assert!(p.is_complete());
    }

    #[test]
    fn parses_openai_sse_split_anywhere_with_comments() {
        let sse = concat!(
            ": keep-alive\n\n",
            "data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
            "data: {\"id\":\"1\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"prompt_tokens_details\":{\"cached_tokens\":2}}}\n\n",
            "data: [DONE]\n\n",
        );
        let mut p = UsageParser::new();
        for byte in sse.as_bytes().chunks(3) {
            p.feed(byte);
        }
        p.finish();
        assert_eq!(p.input_tokens(), Some(10));
        assert_eq!(p.output_tokens(), Some(5));
        assert_eq!(p.cache_read_tokens(), Some(2));
        assert!(p.is_complete());
    }

    #[test]
    fn handles_multiline_data_and_crlf() {
        // JSON split across two data: lines (joined with newline).
        let sse = "event: message_completed\r\ndata: {\"type\":\"message_stop\",\r\ndata: \"extra\":1}\r\n\r\n";
        let mut p = UsageParser::new();
        p.feed(sse.as_bytes());
        p.finish();
        assert!(p.is_complete());
    }

    #[test]
    fn parses_anthropic_stream_events() {
        let sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":20,\"cache_read_input_tokens\":5,\"output_tokens\":1}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":30}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let mut p = UsageParser::new();
        for chunk in sse.as_bytes().chunks(7) {
            p.feed(chunk);
        }
        p.finish();
        assert_eq!(p.input_tokens(), Some(25)); // 20 raw + 5 cache_read (inclusive)
        assert_eq!(p.output_tokens(), Some(30));
        assert_eq!(p.cache_read_tokens(), Some(5));
        assert!(p.is_complete());
    }

    #[test]
    fn parses_anthropic_json_usage() {
        let body = br#"{"type":"message","usage":{"input_tokens":11,"output_tokens":22,"cache_read_input_tokens":3}}"#;
        let mut p = UsageParser::new();
        p.feed(body);
        p.finish();
        assert_eq!(p.input_tokens(), Some(14)); // 11 raw + 3 cache_read (inclusive)
        assert_eq!(p.output_tokens(), Some(22));
        assert_eq!(p.cache_read_tokens(), Some(3));
        assert!(p.is_complete());
    }

    #[test]
    fn parses_responses_sse_usage() {
        let sse = concat!(
            "event: response.output_text.delta\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
            "event: response.completed\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":8,\"output_tokens\":6,\"input_tokens_details\":{\"cached_tokens\":1}}}}\n\n",
        );
        let mut p = UsageParser::new();
        for chunk in sse.as_bytes().chunks(11) {
            p.feed(chunk);
        }
        p.finish();
        assert_eq!(p.input_tokens(), Some(8));
        assert_eq!(p.output_tokens(), Some(6));
        assert_eq!(p.cache_read_tokens(), Some(1));
        assert!(p.is_complete());
    }

    #[test]
    fn parses_responses_json_usage() {
        let body = br#"{"object":"response","usage":{"input_tokens":2,"output_tokens":3,"input_tokens_details":{"cached_tokens":1}}}"#;
        let mut p = UsageParser::new();
        p.feed(body);
        p.finish();
        assert_eq!(p.input_tokens(), Some(2));
        assert_eq!(p.output_tokens(), Some(3));
        assert_eq!(p.cache_read_tokens(), Some(1));
        assert!(p.is_complete());
    }

    #[test]
    fn sse_without_terminal_marker_is_incomplete() {
        let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n";
        let mut p = UsageParser::new();
        p.feed(sse.as_bytes());
        p.finish();
        assert!(!p.is_complete());
        assert!(!p.has_error());
        assert_eq!(p.input_tokens(), None);
    }

    #[test]
    fn stream_error_is_not_complete() {
        let sse = concat!(
            "event: error\n",
            "data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"busy secret\"}}\n\n",
        );
        let mut p = UsageParser::new();
        p.feed(sse.as_bytes());
        p.finish();
        assert!(!p.is_complete());
        assert!(p.has_error());
        assert_eq!(p.error_category(), Some("upstream_error"));
    }

    #[test]
    fn done_without_trailing_newline_works() {
        let mut p = UsageParser::new();
        p.feed(b"data: [DONE]");
        p.finish();
        assert!(p.is_complete());
    }

    #[test]
    fn json_error_envelope_is_error_not_complete() {
        let mut p = UsageParser::new();
        p.feed(br#"{"error":{"message":"provider secret detail","type":"server_error"}}"#);
        p.finish();
        assert!(p.has_error());
        assert!(!p.is_complete());
        assert_eq!(p.error_category(), Some("upstream_error"));
    }

    #[test]
    fn oversized_sse_line_is_dropped_and_skips_parsing() {
        let mut p = UsageParser::new();
        let chunk = vec![b'a'; MAX_SSE_LINE_BYTES + 1];
        p.feed(&chunk);
        assert!(p.overflowed());
        assert!(!p.is_complete());
        assert_eq!(p.input_tokens(), None);
        assert_eq!(p.output_tokens(), None);
        assert_eq!(p.cache_read_tokens(), None);
        assert!(p.sse_buf.is_empty());
        assert!(p.raw.is_empty());

        // Later valid events must be ignored after overflow.
        p.feed(b"\ndata: {\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":3}}\n\ndata: [DONE]\n\n");
        p.finish();
        assert!(p.overflowed());
        assert!(!p.is_complete());
        assert_eq!(p.input_tokens(), None);
        assert_eq!(p.output_tokens(), None);
    }

    #[test]
    fn oversized_sse_line_split_across_chunks_overflows() {
        let mut p = UsageParser::new();
        let part = vec![b'b'; 256 * 1024];
        for _ in 0..5 {
            p.feed(&part);
        }
        assert!(p.overflowed());
        assert!(p.sse_buf.is_empty());
        assert!(!p.is_complete());
    }

    #[test]
    fn oversized_multiline_sse_event_overflows() {
        let mut p = UsageParser::new();
        let line = format!("data: {}\n", "x".repeat(4096));
        for _ in 0..300 {
            p.feed(line.as_bytes());
            if p.overflowed() {
                break;
            }
        }
        assert!(p.overflowed());
        assert!(p.data_lines.is_empty());
        assert!(!p.is_complete());
    }

    #[test]
    fn oversized_json_body_is_discarded_and_usage_unknown() {
        let mut p = UsageParser::new();
        p.feed(b"{");
        let chunk = vec![b' '; 1024 * 1024];
        for _ in 0..9 {
            p.feed(&chunk);
            if p.overflowed() {
                break;
            }
        }
        assert!(p.overflowed());
        assert!(p.raw.is_empty());
        assert_eq!(p.input_tokens(), None);
        assert_eq!(p.output_tokens(), None);
        assert_eq!(p.cache_read_tokens(), None);
        p.finish();
        assert!(!p.is_complete());
        assert!(!p.parse_failed());
        assert_eq!(p.input_tokens(), None);
    }

    #[test]
    fn unknown_whitespace_body_overflow_is_bounded() {
        let mut p = UsageParser::new();
        let chunk = vec![b' '; 1024 * 1024];
        for _ in 0..9 {
            p.feed(&chunk);
            if p.overflowed() {
                break;
            }
        }
        assert!(p.overflowed());
        assert!(p.raw.is_empty());
        assert_eq!(p.input_tokens(), None);
    }

    #[test]
    fn huge_chunk_with_many_small_sse_lines_still_parses() {
        let mut sse = String::new();
        for _ in 0..2000 {
            sse.push_str(": comment line padded a little bit\n\n");
        }
        sse.push_str(
            "data: {\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":4}}\n\ndata: [DONE]\n\n",
        );
        let mut p = UsageParser::new();
        p.feed(sse.as_bytes());
        p.finish();
        assert!(!p.overflowed());
        assert_eq!(p.input_tokens(), Some(3));
        assert_eq!(p.output_tokens(), Some(4));
        assert!(p.is_complete());
    }
}
