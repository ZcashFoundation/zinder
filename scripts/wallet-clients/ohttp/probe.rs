//! Measure the isolated relay route with the pinned client's chunk decoder and wallet limits.
//! The probe is an external example, built outside the Zinder workspace. Its plain key fetch
//! through the simulator is suitable only on the disposable network.
//!
//! Each input line holds `METHOD TIMEOUT PAYLOAD`. The unframed protobuf is hex. A dash
//! means no gRPC timeout or an empty payload. Up to 128 calls start at a common barrier.
//!
//! Output lines identify each request by its zero-based index.
//! - `M INDEX ELAPSED_NS PROTOBUF_HEX` for each message unless `--summary` is set.
//! - `D INDEX STATUS START_NS HEAD_NS FIRST_NS LAST_NS MAX_GAP_NS TOTAL_NS SEALED_BYTES
//!   GRPC_BYTES MESSAGES PUSHBACK_MS` after the authenticated end, including gRPC errors.
//! - `E INDEX CATEGORY` followed by the same measurements for a failed or partial call.
//!
//! Start times share an epoch. Other times are relative to dispatch. The maximum gap spans
//! successive complete messages. A missing measurement is zero. Absent pushback uses a dash
//! because Zinder can send -1 to tell the client to stop retrying.

use std::io::{self, BufRead, Read, Write};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use reqwest::blocking::Client;
use reqwest::header::CONTENT_TYPE;
use zodl_ohttp_client::{
    ChunkedResponseDecoder, ChunkedResponseOpener, Error as OhttpError, KEY_CONFIG_MEDIA_TYPE,
    KeyConfig, Limits, MAX_KEY_CONFIG_BYTES, OuterHeaders, OuterOutcome, OuterPolicy,
    OuterResponse, Request, ResponseEvent, SizeGuard, SuccessStatus, check_size,
    classify_outer_response, encapsulate_chunked_request, encode_request,
};
use zodl_ohttp_gateway::hpke::{N_K, N_N};

const CONFIG_URL: &str = "http://relay:8081/ohttp-configs";
const RELAY_URL: &str = "http://relay:8081/relay";
const GATEWAY_AUTHORITY: &str = "ohttp-gateway.example";
const SERVICE_PATH: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/";
const MAX_REQUESTS: usize = 128;
// Use the gRPC default receive limit on both sides of this probe.
const MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
const READ_BUFFER_BYTES: usize = 64 * 1024;
const CONFIG_TIMEOUT: Duration = Duration::from_secs(10);
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(100);
// The simulator and gateway must each remove the synthetic address at their own hop.
const SYNTHETIC_CLIENT_ADDRESS: &str = "192.0.2.77";
// The response nonce is max(Nn, Nk) bytes (RFC 9458 §4.4).
const RESPONSE_NONCE_BYTES: usize = if N_N > N_K { N_N } else { N_K };
const OUTER_POLICY: OuterPolicy = OuterPolicy {
    success: SuccessStatus::Exactly200,
    body_window: Some(0),
    require_response_media_type: true,
};

#[derive(Debug, PartialEq, Eq)]
struct ProbeRequest {
    method: String,
    timeout: Option<String>,
    frame: Vec<u8>,
}

struct Job {
    index: usize,
    sealed: Vec<u8>,
    opener: ChunkedResponseOpener,
    client: Client,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Measure {
    start_ns: u128,
    head_ns: u128,
    first_ns: u128,
    last_ns: u128,
    max_gap_ns: u128,
    total_ns: u128,
    sealed_bytes: usize,
    grpc_bytes: u64,
    messages: u64,
    pushback_ms: Option<i32>,
}

fn main() {
    let summary = match std::env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [] => false,
        [flag] if flag == "--summary" => true,
        _ => exit_usage("usage: zinder-probe [--summary] < requests"),
    };
    let lines = read_lines().unwrap_or_else(|| exit_usage("probe: unreadable input"));
    if lines.is_empty() || lines.len() > MAX_REQUESTS {
        exit_usage("probe: expected 1 to 128 request lines");
    }
    let requests: Vec<Option<ProbeRequest>> = lines.iter().map(|line| parse_line(line)).collect();
    if requests.iter().any(Option::is_none) {
        for (index, request) in requests.iter().enumerate() {
            let category = if request.is_some() {
                "not_sent"
            } else {
                "input"
            };
            let _ = emit(|out| write_record(out, 'E', index, category, &Measure::default()));
        }
        std::process::exit(2);
    }
    let requests: Vec<ProbeRequest> = requests.into_iter().flatten().collect();

    let key = match http_client()
        .map_err(|_| "client_setup")
        .and_then(|client| fetch_key_config(&client))
    {
        Ok(key) => key,
        Err(category) => {
            for index in 0..requests.len() {
                let _ = emit(|out| write_record(out, 'E', index, category, &Measure::default()));
            }
            std::process::exit(1);
        }
    };

    let mut failed = false;
    let mut jobs = Vec::with_capacity(requests.len());
    for (index, request) in requests.iter().enumerate() {
        match prepare(index, request, &key) {
            Ok(job) => jobs.push(job),
            Err(category) => {
                failed = true;
                let _ = emit(|out| write_record(out, 'E', index, category, &Measure::default()));
            }
        }
    }

    let barrier = Arc::new(Barrier::new(jobs.len()));
    let epoch = Instant::now();
    let workers: Vec<_> = jobs
        .into_iter()
        .map(|job| {
            let index = job.index;
            let barrier = Arc::clone(&barrier);
            (
                index,
                thread::spawn(move || run(job, epoch, &barrier, summary)),
            )
        })
        .collect();
    for (index, worker) in workers {
        let succeeded = worker.join().unwrap_or_else(|_| {
            let _ = emit(|out| write_record(out, 'E', index, "panic", &Measure::default()));
            false
        });
        failed |= !succeeded;
    }
    std::process::exit(i32::from(failed));
}

fn exit_usage(message: &str) -> ! {
    eprintln!("{message}");
    std::process::exit(2);
}

fn read_lines() -> Option<Vec<String>> {
    io::stdin()
        .lock()
        .lines()
        .take(MAX_REQUESTS + 1)
        .collect::<Result<_, _>>()
        .ok()
}

fn parse_line(line: &str) -> Option<ProbeRequest> {
    let mut fields = line.split(' ');
    let (Some(method), Some(timeout), Some(payload), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return None;
    };
    let mut method_chars = method.chars();
    let method_ok = method.len() <= 64
        && method_chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && method_chars.all(|c| c.is_ascii_alphanumeric());
    if !method_ok {
        return None;
    }
    let timeout = match timeout {
        "-" => None,
        text if is_grpc_timeout(text) => Some(text.to_owned()),
        _ => return None,
    };
    let payload = match payload {
        "-" => Vec::new(),
        "" => return None,
        hex_text => hex::decode(hex_text).ok()?,
    };
    if payload.len() > MAX_MESSAGE_BYTES {
        return None;
    }
    let length = u32::try_from(payload.len()).ok()?;
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&payload);
    Some(ProbeRequest {
        method: method.to_owned(),
        timeout,
        frame,
    })
}

fn is_grpc_timeout(text: &str) -> bool {
    let Some((unit, digits)) = text.as_bytes().split_last() else {
        return false;
    };
    (1..=8).contains(&digits.len())
        && digits.iter().all(u8::is_ascii_digit)
        && b"HMSmun".contains(unit)
}

fn inner_request(request: &ProbeRequest) -> Request {
    let mut inner = Request::new(
        "POST",
        GATEWAY_AUTHORITY,
        format!("{SERVICE_PATH}{}", request.method),
    )
    .header("content-type", "application/grpc")
    .header("grpc-accept-encoding", "identity")
    .header("x-zinder-client-address", SYNTHETIC_CLIENT_ADDRESS)
    .header("x-forwarded-for", SYNTHETIC_CLIENT_ADDRESS);
    if let Some(timeout) = &request.timeout {
        inner = inner.header("grpc-timeout", timeout.as_str());
    }
    inner.body(request.frame.clone())
}

fn relay_post_headers() -> Vec<(&'static str, String)> {
    let mut headers = OuterHeaders::LIBRARY.relay_post(None);
    headers.push(("X-Forwarded-For", SYNTHETIC_CLIENT_ADDRESS.to_owned()));
    headers.push(("Forwarded", format!("for={SYNTHETIC_CLIENT_ADDRESS}")));
    headers
}

fn seal(
    request: &ProbeRequest,
    key: &KeyConfig,
) -> Result<(Vec<u8>, ChunkedResponseOpener), &'static str> {
    let encoded = encode_request(&inner_request(request)).map_err(|_| "encode")?;
    let (sealed, opener) = encapsulate_chunked_request(key, &encoded).map_err(|_| "seal")?;
    check_size(sealed.len(), Limits::WALLET.max_sealed_request_bytes)
        .map_err(|_| "request_too_large")?;
    Ok((sealed, opener))
}

/// Each request gets its own client, so every exchange opens its own connection.
fn prepare(index: usize, request: &ProbeRequest, key: &KeyConfig) -> Result<Job, &'static str> {
    let (sealed, opener) = seal(request, key)?;
    let client = http_client().map_err(|_| "client_setup")?;
    Ok(Job {
        index,
        sealed,
        opener,
        client,
    })
}

// Set the timeout on each request so it covers the entire body across successive reads.
fn http_client() -> reqwest::Result<Client> {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
}

fn fetch_key_config(client: &Client) -> Result<KeyConfig, &'static str> {
    let mut request = client.get(CONFIG_URL).timeout(CONFIG_TIMEOUT);
    for (name, field) in OuterHeaders::LIBRARY.key_fetch_plain(None) {
        request = request.header(name, field);
    }
    let response = request.send().map_err(|_| "config_transport")?;
    if !SuccessStatus::Exactly200.accepts(response.status().as_u16()) {
        return Err("config_status");
    }
    let media_type_ok = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|header| header.to_str().ok())
        .and_then(|media_type| media_type.split(';').next())
        .is_some_and(|essence| essence.trim().eq_ignore_ascii_case(KEY_CONFIG_MEDIA_TYPE));
    if !media_type_ok {
        return Err("config_media");
    }
    let mut document = Vec::new();
    response
        .take(MAX_KEY_CONFIG_BYTES as u64 + 1)
        .read_to_end(&mut document)
        .map_err(|_| "config_transport")?;
    check_size(document.len(), Limits::WALLET.max_key_config_bytes)
        .map_err(|_| "config_too_large")?;
    KeyConfig::select(&document).map_err(|_| "config_invalid")
}

fn run(job: Job, epoch: Instant, barrier: &Barrier, summary: bool) -> bool {
    barrier.wait();
    let dispatched = Instant::now();
    let index = job.index;
    let mut grpc = GrpcResponse::new(!summary);
    let mut body = SealedBody::new(&job.opener, Limits::WALLET.max_sealed_response_bytes);
    let outcome = exchange(job, dispatched, &mut grpc, &mut body);
    let measure = Measure {
        start_ns: dispatched.duration_since(epoch).as_nanos(),
        total_ns: dispatched.elapsed().as_nanos(),
        sealed_bytes: body.seen(),
        ..grpc.measure()
    };
    let printed = match &outcome {
        Ok(status) => emit(|out| write_record(out, 'D', index, &status.to_string(), &measure)),
        Err(category) => emit(|out| write_record(out, 'E', index, category, &measure)),
    };
    outcome.is_ok() && printed.is_ok()
}

fn exchange(
    job: Job,
    dispatched: Instant,
    grpc: &mut GrpcResponse,
    body: &mut SealedBody,
) -> Result<u32, String> {
    let Job {
        index,
        sealed,
        client,
        ..
    } = job;
    let mut request = client.post(RELAY_URL).timeout(EXCHANGE_TIMEOUT);
    for (name, field) in relay_post_headers() {
        request = request.header(name, field);
    }
    let mut response = request.body(sealed).send().map_err(|error| {
        if error.is_timeout() {
            "timeout"
        } else if error.is_connect() {
            "connect"
        } else {
            "transport"
        }
        .to_owned()
    })?;
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|header| header.to_str().ok());
    let outer = OuterResponse {
        status,
        content_type,
        body: &[],
    };
    match classify_outer_response(&OUTER_POLICY, &outer, 0) {
        OuterOutcome::Sealed => {}
        OuterOutcome::WrongMediaType { .. } => return Err("outer_media".to_owned()),
        _ => return Err(format!("outer_{status}")),
    }
    if let Some(declared) = response.content_length() {
        body.check_declared(declared)?;
    }

    let mut buffer = vec![0; READ_BUFFER_BYTES];
    let mut print_message = |elapsed: u128, payload: &[u8]| {
        emit(|out| write_message_line(out, index, elapsed, payload))
    };
    loop {
        let read = match response.read(&mut buffer) {
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(read_category(&error).to_owned()),
        };
        // One timestamp per read, so the times do not depend on where chunks end inside it.
        let now = dispatched.elapsed().as_nanos();
        let mut apply = |events| grpc.apply(events, now, &mut print_message);
        if read == 0 {
            body.finish(&mut apply)?;
            break;
        }
        body.read(&buffer[..read], &mut apply)?;
    }
    grpc.finish().map_err(str::to_owned)
}

/// The pinned decoder discards every event from a failed push. Split reads at chunk
/// boundaries so a later error cannot erase a complete authenticated message.
struct SealedBody {
    decoder: ChunkedResponseDecoder,
    cursor: ChunkCursor,
    guard: SizeGuard,
    limit: Option<usize>,
}

impl SealedBody {
    fn new(opener: &ChunkedResponseOpener, limit: Option<usize>) -> Self {
        Self {
            decoder: ChunkedResponseDecoder::from_opener(opener),
            cursor: ChunkCursor::Nonce(RESPONSE_NONCE_BYTES),
            guard: SizeGuard::new(limit),
            limit,
        }
    }

    fn check_declared(&self, declared: u64) -> Result<(), String> {
        self.guard
            .check_declared(declared)
            .map_err(|_| "too_large".to_owned())
    }

    /// Count the full read, including any bytes beyond the limit. Only decode the allowed prefix.
    fn read(
        &mut self,
        bytes: &[u8],
        apply: &mut impl FnMut(Vec<ResponseEvent>) -> Result<(), String>,
    ) -> Result<(), String> {
        let allowed = self
            .limit
            .map_or(bytes.len(), |limit| limit.saturating_sub(self.guard.seen()))
            .min(bytes.len());
        let counted = self.guard.push(bytes.len());
        let mut rest = &bytes[..allowed];
        while !rest.is_empty() {
            let (head, tail) = rest.split_at(self.cursor.advance(rest));
            apply(
                self.decoder
                    .push(head)
                    .map_err(|error| decode_category(&error).to_owned())?,
            )?;
            rest = tail;
        }
        counted.map_err(|_| "too_large".to_owned())
    }

    fn finish(
        &mut self,
        apply: &mut impl FnMut(Vec<ResponseEvent>) -> Result<(), String>,
    ) -> Result<(), String> {
        apply(
            self.decoder
                .finish()
                .map_err(|error| decode_category(&error).to_owned())?,
        )
    }

    fn seen(&self) -> usize {
        self.guard.seen()
    }
}

/// Track framing across reads per draft-ietf-ohai-chunked-ohttp-08 §5 and RFC 9000 §16.
/// A zero length starts the final chunk, which extends to EOF. The decoder enforces limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChunkCursor {
    /// Nonce bytes still to come.
    Nonce(usize),
    /// Before a length prefix.
    Prefix,
    /// Inside a length prefix: the length so far and the prefix bytes still to come.
    Length {
        so_far: u64,
        missing: usize,
    },
    /// Sealed bytes of a non-final chunk still to come.
    Sealed(u64),
    Final,
}

impl ChunkCursor {
    /// How many leading bytes of `bytes` reach the end of the next non-final chunk, or all of
    /// them when no chunk ends inside. At least one for non-empty `bytes`.
    fn advance(&mut self, bytes: &[u8]) -> usize {
        let mut at = 0;
        while let Some(&byte) = bytes.get(at) {
            let available = bytes.len() - at;
            match *self {
                Self::Nonce(missing) if missing <= available => {
                    at += missing;
                    *self = Self::Prefix;
                }
                Self::Nonce(missing) => {
                    *self = Self::Nonce(missing - available);
                    return bytes.len();
                }
                Self::Prefix => {
                    at += 1;
                    let width = 1_usize << (byte >> 6);
                    *self = Self::length(u64::from(byte & 0x3f), width - 1);
                }
                Self::Length { so_far, missing } => {
                    at += 1;
                    *self = Self::length((so_far << 8) | u64::from(byte), missing - 1);
                }
                Self::Sealed(missing) => match usize::try_from(missing) {
                    Ok(missing) if missing <= available => {
                        *self = Self::Prefix;
                        return at + missing;
                    }
                    _ => {
                        *self = Self::Sealed(missing - available as u64);
                        return bytes.len();
                    }
                },
                Self::Final => return bytes.len(),
            }
        }
        at
    }

    fn length(so_far: u64, missing: usize) -> Self {
        match (missing, so_far) {
            (0, 0) => Self::Final,
            (0, _) => Self::Sealed(so_far),
            _ => Self::Length { so_far, missing },
        }
    }
}

fn read_category(error: &io::Error) -> &'static str {
    let timed_out = error.kind() == io::ErrorKind::TimedOut
        || error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<reqwest::Error>())
            .is_some_and(reqwest::Error::is_timeout);
    if timed_out { "timeout" } else { "transport" }
}

fn decode_category(error: &OhttpError) -> &'static str {
    match error {
        OhttpError::Open => "open",
        OhttpError::Truncated => "truncated",
        OhttpError::TooLarge { .. } => "too_large",
        OhttpError::NotAResponse => "not_response",
        OhttpError::BhttpFormat(_) => "bhttp",
        _ => "decode",
    }
}

/// Validates the inner response as a gRPC stream and times its messages, holding at most one
/// message, and none when payloads are not printed.
#[derive(Default)]
struct GrpcResponse {
    retain_payloads: bool,
    head_seen: bool,
    head_status: Option<u32>,
    pushback: Option<i32>,
    status: Option<u32>,
    ended: bool,
    frame_header: [u8; 5],
    header_filled: usize,
    /// Remaining payload bytes, or `None` while reading a header.
    remaining: Option<usize>,
    message: Vec<u8>,
    head_ns: u128,
    first_ns: u128,
    last_ns: u128,
    max_gap_ns: u128,
    messages: u64,
    grpc_bytes: u64,
}

impl GrpcResponse {
    fn new(retain_payloads: bool) -> Self {
        Self {
            retain_payloads,
            ..Self::default()
        }
    }

    fn apply(
        &mut self,
        events: Vec<ResponseEvent>,
        now: u128,
        on_message: &mut impl FnMut(u128, &[u8]) -> io::Result<()>,
    ) -> Result<(), String> {
        for event in events {
            if self.ended {
                return Err("bhttp".to_owned());
            }
            match event {
                ResponseEvent::Head { status, headers } => self.head(status, &headers, now)?,
                ResponseEvent::Data(bytes) => self.data(&bytes, now, on_message)?,
                ResponseEvent::Trailers(fields) => self.trailers(&fields)?,
                ResponseEvent::End => self.ended = true,
            }
        }
        Ok(())
    }

    fn head(&mut self, status: u16, headers: &[(String, String)], now: u128) -> Result<(), String> {
        if self.head_seen {
            return Err("bhttp".to_owned());
        }
        self.head_seen = true;
        self.head_ns = now;
        if status != 200 {
            return Err(format!("http_{status}"));
        }
        let content_types: Vec<&str> = field_values(headers, "content-type").collect();
        let grpc_content_type =
            matches!(content_types.as_slice(), [media_type] if is_grpc_media_type(media_type));
        if !grpc_content_type {
            return Err("content_type".to_owned());
        }
        if field_values(headers, "grpc-encoding").any(|encoding| encoding != "identity") {
            return Err("bad_identity".to_owned());
        }
        self.head_status =
            single_field(headers, "grpc-status", parse_grpc_status, "bad_grpc_status")?;
        self.pushback = single_field(
            headers,
            "grpc-retry-pushback-ms",
            parse_pushback,
            "bad_pushback",
        )?;
        Ok(())
    }

    fn data(
        &mut self,
        mut bytes: &[u8],
        now: u128,
        on_message: &mut impl FnMut(u128, &[u8]) -> io::Result<()>,
    ) -> Result<(), String> {
        if !self.head_seen || self.status.is_some() || self.head_status.is_some() {
            return Err("bad_frame".to_owned());
        }
        self.grpc_bytes += bytes.len() as u64;
        while !bytes.is_empty() {
            if let Some(remaining) = self.remaining {
                let take = remaining.min(bytes.len());
                if self.retain_payloads {
                    self.message.extend_from_slice(&bytes[..take]);
                }
                bytes = &bytes[take..];
                self.remaining = Some(remaining - take);
            } else {
                let take = (5 - self.header_filled).min(bytes.len());
                self.frame_header[self.header_filled..self.header_filled + take]
                    .copy_from_slice(&bytes[..take]);
                self.header_filled += take;
                bytes = &bytes[take..];
                if self.header_filled < 5 {
                    continue;
                }
                self.header_filled = 0;
                match self.frame_header[0] {
                    0 => {}
                    1 => return Err("bad_identity".to_owned()),
                    _ => return Err("bad_frame".to_owned()),
                }
                let [_, length @ ..] = self.frame_header;
                let length = usize::try_from(u32::from_be_bytes(length))
                    .map_err(|_| "message_too_large".to_owned())?;
                if length > MAX_MESSAGE_BYTES {
                    return Err("message_too_large".to_owned());
                }
                self.remaining = Some(length);
            }
            if self.remaining == Some(0) {
                self.complete_message(now, on_message)?;
            }
        }
        Ok(())
    }

    fn complete_message(
        &mut self,
        now: u128,
        on_message: &mut impl FnMut(u128, &[u8]) -> io::Result<()>,
    ) -> Result<(), String> {
        self.remaining = None;
        if self.messages == 0 {
            self.first_ns = now;
        } else {
            self.max_gap_ns = self.max_gap_ns.max(now.saturating_sub(self.last_ns));
        }
        self.last_ns = now;
        self.messages += 1;
        if self.retain_payloads {
            on_message(now, &self.message).map_err(|_| "output".to_owned())?;
            self.message.clear();
        }
        Ok(())
    }

    fn trailers(&mut self, fields: &[(String, String)]) -> Result<(), String> {
        if !self.head_seen || self.status.is_some() {
            return Err("bhttp".to_owned());
        }
        if self.header_filled != 0 || self.remaining.is_some() {
            return Err("truncated_frame".to_owned());
        }
        let status = single_field(fields, "grpc-status", parse_grpc_status, "bad_grpc_status")?;
        let pushback = single_field(
            fields,
            "grpc-retry-pushback-ms",
            parse_pushback,
            "bad_pushback",
        )?;
        // A Trailers-Only answer carries its status in the head, with no body and no
        // status in the (empty) trailer section.
        match (status, self.head_status) {
            (Some(status), None) => {
                self.status = Some(status);
                self.pushback = pushback;
            }
            (None, Some(status)) if pushback.is_none() => self.status = Some(status),
            (Some(_), Some(_)) => return Err("bad_grpc_status".to_owned()),
            (None, _) => return Err("no_grpc_status".to_owned()),
        }
        Ok(())
    }

    fn finish(&self) -> Result<u32, &'static str> {
        let Some(status) = self.status else {
            return Err(if self.head_seen {
                "no_grpc_status"
            } else {
                "not_response"
            });
        };
        if !self.ended {
            return Err("missing_end");
        }
        Ok(status)
    }

    fn measure(&self) -> Measure {
        Measure {
            head_ns: self.head_ns,
            first_ns: self.first_ns,
            last_ns: self.last_ns,
            max_gap_ns: self.max_gap_ns,
            grpc_bytes: self.grpc_bytes,
            messages: self.messages,
            pushback_ms: self.pushback,
            ..Measure::default()
        }
    }
}

fn field_values<'a>(
    fields: &'a [(String, String)],
    name: &'a str,
) -> impl Iterator<Item = &'a str> + 'a {
    fields
        .iter()
        .filter(move |(field, _)| field.eq_ignore_ascii_case(name))
        .map(|(_, field)| field.as_str())
}

fn single_field<T>(
    fields: &[(String, String)],
    name: &str,
    parse: fn(&str) -> Option<T>,
    category: &str,
) -> Result<Option<T>, String> {
    let mut values = field_values(fields, name);
    match (values.next(), values.next()) {
        (None, _) => Ok(None),
        (Some(field), None) => parse(field).map(Some).ok_or_else(|| category.to_owned()),
        (Some(_), Some(_)) => Err(category.to_owned()),
    }
}

fn is_grpc_media_type(media_type: &str) -> bool {
    let essence = media_type.split(';').next().unwrap_or_default().trim();
    let lower = essence.to_ascii_lowercase();
    lower == "application/grpc"
        || lower
            .strip_prefix("application/grpc+")
            .is_some_and(|suffix| !suffix.is_empty())
}

fn parse_grpc_status(text: &str) -> Option<u32> {
    if text.is_empty() || text.len() > 10 || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok().filter(|code| *code <= 16)
}

fn parse_pushback(text: &str) -> Option<i32> {
    text.parse().ok()
}

/// Writes one complete line to stdout under its lock, so lines of concurrent requests never
/// interleave, and flushes it.
fn emit(write_line: impl FnOnce(&mut dyn Write) -> io::Result<()>) -> io::Result<()> {
    let stdout = io::stdout();
    let mut out = stdout.lock();
    write_line(&mut out)?;
    out.flush()
}

fn write_message_line(
    out: &mut dyn Write,
    index: usize,
    elapsed_ns: u128,
    payload: &[u8],
) -> io::Result<()> {
    write!(out, "M {index} {elapsed_ns} ")?;
    if payload.is_empty() {
        out.write_all(b"-")?;
    }
    let mut hex_text = [0u8; 8192];
    for piece in payload.chunks(hex_text.len() / 2) {
        let text = &mut hex_text[..piece.len() * 2];
        hex::encode_to_slice(piece, text).map_err(io::Error::other)?;
        out.write_all(text)?;
    }
    out.write_all(b"\n")
}

fn write_record(
    out: &mut dyn Write,
    kind: char,
    index: usize,
    label: &str,
    m: &Measure,
) -> io::Result<()> {
    writeln!(
        out,
        "{kind} {index} {label} {} {} {} {} {} {} {} {} {} {}",
        m.start_ns,
        m.head_ns,
        m.first_ns,
        m.last_ns,
        m.max_gap_ns,
        m.total_ns,
        m.sealed_bytes,
        m.grpc_bytes,
        m.messages,
        m.pushback_ms
            .map_or_else(|| "-".to_owned(), |delay_ms| delay_ms.to_string()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, field_value: &str) -> (String, String) {
        (name.to_owned(), field_value.to_owned())
    }

    fn grpc_headers() -> Vec<(String, String)> {
        vec![field("content-type", "application/grpc")]
    }

    fn status(code: &str) -> Vec<(String, String)> {
        vec![field("grpc-status", code)]
    }

    fn frame(payload: &[u8], flag: u8) -> Vec<u8> {
        let length = u32::try_from(payload.len()).unwrap_or(u32::MAX);
        [&[flag][..], &length.to_be_bytes(), payload].concat()
    }

    fn head() -> ResponseEvent {
        ResponseEvent::Head {
            status: 200,
            headers: grpc_headers(),
        }
    }

    struct Driven {
        grpc: GrpcResponse,
        messages: Vec<(u128, Vec<u8>)>,
        outcome: Result<u32, String>,
    }

    /// Feeds the events in separate batches, timestamped 10, 20, 30, ... ns.
    fn drive(retain: bool, batches: Vec<Vec<ResponseEvent>>) -> Driven {
        let mut grpc = GrpcResponse::new(retain);
        let mut messages = Vec::new();
        let mut collect = |at: u128, payload: &[u8]| {
            messages.push((at, payload.to_vec()));
            Ok(())
        };
        let mut outcome = Ok(());
        for (step, events) in (1u128..).zip(batches) {
            outcome = grpc.apply(events, step * 10, &mut collect);
            if outcome.is_err() {
                break;
            }
        }
        let outcome = outcome.and_then(|()| grpc.finish().map_err(str::to_owned));
        Driven {
            grpc,
            messages,
            outcome,
        }
    }

    fn category(events: Vec<ResponseEvent>) -> String {
        drive(true, vec![events])
            .outcome
            .map_or_else(|category| category, |_| "accepted".to_owned())
    }

    #[test]
    fn parses_request_lines_exactly() {
        assert_eq!(
            parse_line("GetBlock 5S 0a02"),
            Some(ProbeRequest {
                method: "GetBlock".into(),
                timeout: Some("5S".into()),
                frame: vec![0, 0, 0, 0, 2, 0x0a, 0x02],
            })
        );
        let empty = parse_line("GetLatestBlock - -").map(|request| request.frame);
        assert_eq!(empty, Some(vec![0, 0, 0, 0, 0]));
        for timeout in ["2H", "1M", "1500m", "7u", "99999999n"] {
            let line = format!("GetBlock {timeout} -");
            assert!(parse_line(&line).is_some(), "{line:?}");
        }
        for bad in [
            "",
            "GetBlock",
            "GetBlock -",
            "GetBlock - - extra",
            "GetBlock  - -",
            "GetBlock - 0a0",
            "GetBlock - zz",
            "GetBlock - ",
            "Get/Block - -",
            "1GetBlock - -",
            "GetBlock S -",
            "GetBlock 5 -",
            "GetBlock 123456789S -",
            "GetBlock 5s -",
            "GetBlock -5S -",
            "GetBlock 5é -",
        ] {
            assert_eq!(parse_line(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn builds_the_inner_grpc_request() -> Result<(), String> {
        let request = parse_line("GetBlockRange 80S 0a00").ok_or("rejected")?;
        let inner = inner_request(&request);
        assert_eq!(inner.method, "POST");
        assert_eq!(inner.authority, "ohttp-gateway.example");
        assert_eq!(
            inner.path,
            "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange"
        );
        assert_eq!(
            inner.headers,
            vec![
                field("content-type", "application/grpc"),
                field("grpc-accept-encoding", "identity"),
                field("x-zinder-client-address", "192.0.2.77"),
                field("x-forwarded-for", "192.0.2.77"),
                field("grpc-timeout", "80S"),
            ]
        );
        assert_eq!(inner.body, vec![0, 0, 0, 0, 2, 0x0a, 0x00]);
        let untimed = parse_line("GetLatestBlock - -").ok_or("rejected")?;
        let untimed = inner_request(&untimed);
        assert!(
            untimed
                .headers
                .iter()
                .all(|(name, _)| name != "grpc-timeout")
        );
        Ok(())
    }

    #[test]
    fn posts_the_synthetic_address_and_no_trace_id() {
        let headers = relay_post_headers();
        let get = |name: &str| {
            headers
                .iter()
                .filter(|(header, _)| header.eq_ignore_ascii_case(name))
                .map(|(_, field)| field.as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(get("x-forwarded-for"), ["192.0.2.77"]);
        assert_eq!(get("forwarded"), ["for=192.0.2.77"]);
        assert_eq!(get("content-type"), ["message/ohttp-chunked-req"]);
        assert!(get("x-client-trace-id").is_empty());
    }

    fn sample_request() -> Result<(Vec<u8>, ChunkedResponseOpener), String> {
        let mut document = vec![0, 41, 7, 0x00, 0x20, 9];
        document.extend_from_slice(&[0; 31]);
        document.extend_from_slice(&[0, 4, 0x00, 0x01, 0x00, 0x01]);
        let key = KeyConfig::select(&document).map_err(|error| error.to_string())?;
        let request = parse_line("GetLatestBlock 10S -").ok_or("rejected")?;
        seal(&request, &key).map_err(str::to_owned)
    }

    #[test]
    fn seals_to_a_selected_key() -> Result<(), String> {
        let (sealed, _) = sample_request()?;
        assert_eq!(&sealed[..7], &[7, 0x00, 0x20, 0x00, 0x01, 0x00, 0x01]);
        Ok(())
    }

    #[test]
    fn wallet_rejects_an_oversized_chunk_before_reading_its_payload() -> Result<(), String> {
        let (_, opener) = sample_request()?;
        // The nonce precedes a four-byte QUIC variable-length integer.
        let prefix = |length: u32| {
            [
                [0; RESPONSE_NONCE_BYTES].as_slice(),
                &(0x8000_0000_u32 | length).to_be_bytes(),
            ]
            .concat()
        };
        let mut at_limit = ChunkedResponseDecoder::from_opener(&opener);
        assert!(
            at_limit
                .push(&prefix(65_552))
                .is_ok_and(|events| events.is_empty())
        );
        let mut over_limit = ChunkedResponseDecoder::from_opener(&opener);
        assert!(matches!(
            over_limit.push(&prefix(65_553)),
            Err(OhttpError::BhttpFormat(_))
        ));
        Ok(())
    }

    /// Bytes the gateway seals for a real request: the nonce, a non-final chunk per part with
    /// its length prefix rewritten to the given width, then the final chunk, whose zero length
    /// takes eight bytes.
    fn gateway_response(
        parts: &[(&[u8], usize)],
    ) -> Result<(ChunkedResponseOpener, Vec<Vec<u8>>), String> {
        use zodl_ohttp_gateway::chunked_stream::ChunkSealer;
        use zodl_ohttp_gateway::hpke::KeyState;
        use zodl_ohttp_gateway::ohttp_chunked::decapsulate_chunked_request;

        let text = |error: anyhow::Error| error.to_string();
        let keys = KeyState::from_keys(&[(1, "15".repeat(32))], &[]).map_err(text)?;
        let key = KeyConfig::select(&keys.public_config()).map_err(|error| error.to_string())?;
        let (sealed, opener) =
            encapsulate_chunked_request(&key, b"request").map_err(|error| error.to_string())?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|error| error.to_string())?;
        let (_, context) = runtime
            .block_on(decapsulate_chunked_request(&sealed[..], &keys))
            .map_err(text)?;
        let nonce = vec![13; RESPONSE_NONCE_BYTES];
        let mut sealer = ChunkSealer::new(&context, &nonce).map_err(text)?;
        let mut pieces = vec![nonce];
        let mut chunk = |plaintext: &[u8], last: bool, width: usize| -> Result<Vec<u8>, String> {
            let sealed = sealer.seal(plaintext, last).map_err(text)?;
            let skip = 1 << (sealed[0] >> 6);
            let length = if last { 0 } else { sealed.len() - skip };
            Ok([&varint(length, width)[..], &sealed[skip..]].concat())
        };
        for &(plaintext, width) in parts {
            pieces.push(chunk(plaintext, false, width)?);
        }
        pieces.push(chunk(b"\0\x0bgrpc-status\x010\0", true, 8)?);
        Ok((opener, pieces))
    }

    /// `number` as a QUIC variable-length integer `width` bytes long.
    fn varint(number: usize, width: usize) -> Vec<u8> {
        let tag = u64::from(width.trailing_zeros()) << (8 * width - 2);
        let encoded = tag | u64::try_from(number).unwrap_or(u64::MAX);
        encoded.to_be_bytes()[8 - width..].to_vec()
    }

    /// Feeds the reads to a sealed body, timestamped 10, 20, 30, ... ns, then ends it.
    fn drive_sealed(
        opener: &ChunkedResponseOpener,
        limit: Option<usize>,
        reads: &[&[u8]],
    ) -> (Driven, usize) {
        let mut body = SealedBody::new(opener, limit);
        let mut grpc = GrpcResponse::new(true);
        let mut messages = Vec::new();
        let mut collect = |at: u128, payload: &[u8]| {
            messages.push((at, payload.to_vec()));
            Ok(())
        };
        let mut outcome = Ok(());
        let ended = reads.iter().copied().map(Some).chain([None]);
        for (step, read) in (1u128..).zip(ended) {
            let mut apply = |events| grpc.apply(events, step * 10, &mut collect);
            outcome = match read {
                Some(read) => body.read(read, &mut apply),
                None => body.finish(&mut apply),
            };
            if outcome.is_err() {
                break;
            }
        }
        let outcome = outcome.and_then(|()| grpc.finish().map_err(str::to_owned));
        let driven = Driven {
            grpc,
            messages,
            outcome,
        };
        (driven, body.seen())
    }

    fn payloads(driven: &Driven) -> Vec<&[u8]> {
        driven
            .messages
            .iter()
            .map(|(_, payload)| &payload[..])
            .collect()
    }

    #[test]
    fn keeps_each_authenticated_chunk_however_reads_split_it() -> Result<(), String> {
        let (opener, pieces) = gateway_response(&[
            (
                b"\x03\x40\xc8\x0ccontent-type\x10application/grpc\0\x06\0\0\0\0\x01a",
                1,
            ),
            (b"\x06\0\0\0\0\x01b", 2),
            (b"\x06\0\0\0\0\x01c", 4),
            (b"\x06\0\0\0\0\x01d", 8),
        ])?;
        let body = pieces.concat();
        let all: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
        for size in [1, 3, 7, body.len()] {
            let reads: Vec<&[u8]> = body.chunks(size).collect();
            let (driven, seen) = drive_sealed(&opener, None, &reads);
            assert_eq!(driven.outcome, Ok(0), "{size}-byte reads");
            assert_eq!(payloads(&driven), all, "{size}-byte reads");
            assert_eq!(seen, body.len());
        }
        let split: Vec<&[u8]> = pieces.iter().map(Vec::as_slice).collect();
        let (driven, _) = drive_sealed(&opener, None, &split);
        let times: Vec<u128> = driven.messages.iter().map(|(at, _)| *at).collect();
        assert_eq!(times, [20, 30, 40, 50]);

        // A chunk that fails to open, and a length past the chunk cap, after a good chunk.
        let mut corrupt = pieces[2].clone();
        if let Some(last) = corrupt.last_mut() {
            *last ^= 1;
        }
        let oversized = 0x8001_0011_u32.to_be_bytes().to_vec();
        for (bad, category) in [(corrupt, "open"), (oversized, "bhttp")] {
            let good = [&pieces[0][..], &pieces[1]].concat();
            let joined = [&good[..], &bad].concat();
            // The pinned decoder loses the good chunk's events when both arrive in one push.
            assert!(
                ChunkedResponseDecoder::from_opener(&opener)
                    .push(&joined)
                    .is_err()
            );
            let fragments: Vec<&[u8]> = joined.chunks(1).collect();
            for reads in [vec![&joined[..]], vec![&good[..], &bad], fragments] {
                let (driven, seen) = drive_sealed(&opener, None, &reads);
                assert_eq!(driven.outcome, Err(category.to_owned()));
                assert_eq!(payloads(&driven), all[..1]);
                assert_eq!(seen, joined.len());
            }
        }

        // A read that crosses the limit decodes only the chunks that end within it.
        let through_b = pieces[..3].iter().map(Vec::len).sum::<usize>();
        for (limit, kept) in [(through_b - 1, 1), (through_b, 2), (body.len(), 4)] {
            let (driven, seen) = drive_sealed(&opener, Some(limit), &[&body[..]]);
            assert_eq!(payloads(&driven), all[..kept], "limit {limit}");
            assert_eq!(seen, body.len());
            let expected = if kept == 4 {
                Ok(0)
            } else {
                Err("too_large".to_owned())
            };
            assert_eq!(driven.outcome, expected);
        }
        let fragments: Vec<&[u8]> = body.chunks(1).collect();
        let (driven, seen) = drive_sealed(&opener, Some(through_b), &fragments);
        assert_eq!(payloads(&driven), all[..2]);
        assert_eq!(seen, through_b + 1);
        Ok(())
    }

    #[test]
    fn wallet_limit_refuses_one_byte_past_the_sealed_response_cap() {
        let max = Limits::WALLET.max_sealed_response_bytes;
        assert!(check_size(269_484_032, max).is_ok());
        assert!(check_size(269_484_033, max).is_err());
        let mut guard = Limits::WALLET.response_guard();
        assert!(guard.check_declared(269_484_032).is_ok());
        assert!(guard.check_declared(269_484_033).is_err());
        assert!(guard.push(269_484_032).is_ok());
        assert!(guard.push(1).is_err());
        assert_eq!(guard.seen(), 269_484_033);
    }

    #[test]
    fn times_messages_split_across_reads() -> Result<(), String> {
        let body = [frame(b"first", 0), frame(b"", 0), frame(b"third", 0)].concat();
        let (first, rest) = body.split_at(3);
        let (middle, last) = rest.split_at(9);
        let driven = drive(
            true,
            vec![
                vec![head(), ResponseEvent::Data(first.to_vec())],
                vec![ResponseEvent::Data(middle.to_vec())],
                vec![],
                vec![
                    ResponseEvent::Data(last.to_vec()),
                    ResponseEvent::Trailers(vec![
                        field("grpc-status", "0"),
                        field("grpc-retry-pushback-ms", "250"),
                    ]),
                    ResponseEvent::End,
                ],
            ],
        );
        assert_eq!(driven.outcome?, 0);
        assert_eq!(
            driven.messages,
            vec![
                (20, b"first".to_vec()),
                (40, Vec::new()),
                (40, b"third".to_vec())
            ]
        );
        assert_eq!(
            driven.grpc.measure(),
            Measure {
                head_ns: 10,
                first_ns: 20,
                last_ns: 40,
                max_gap_ns: 20,
                grpc_bytes: body.len() as u64,
                messages: 3,
                pushback_ms: Some(250),
                ..Measure::default()
            }
        );
        assert!(driven.grpc.message.is_empty());
        Ok(())
    }

    #[test]
    fn failures_keep_what_arrived_before_them() {
        let driven = drive(
            true,
            vec![
                vec![head(), ResponseEvent::Data(frame(b"a", 0))],
                vec![ResponseEvent::Data(frame(b"b", 0))],
                vec![ResponseEvent::Data(frame(b"c", 2))],
            ],
        );
        assert_eq!(driven.outcome, Err("bad_frame".to_owned()));
        assert_eq!(
            driven.grpc.measure(),
            Measure {
                head_ns: 10,
                first_ns: 10,
                last_ns: 20,
                max_gap_ns: 10,
                grpc_bytes: 18,
                messages: 2,
                ..Measure::default()
            }
        );
        let refused = drive(
            true,
            vec![vec![ResponseEvent::Head {
                status: 503,
                headers: grpc_headers(),
            }]],
        );
        assert_eq!(refused.outcome, Err("http_503".to_owned()));
        assert_eq!(
            refused.grpc.measure(),
            Measure {
                head_ns: 10,
                ..Measure::default()
            }
        );
    }

    #[test]
    fn summary_mode_counts_dense_streams_without_keeping_payloads() -> Result<(), String> {
        let stream = frame(&[0x5a; 3000], 0).repeat(1000);
        let mut batches = vec![vec![head()]];
        batches.extend(
            stream
                .chunks(65_536)
                .map(|piece| vec![ResponseEvent::Data(piece.to_vec())]),
        );
        batches.push(vec![
            ResponseEvent::Trailers(status("0")),
            ResponseEvent::End,
        ]);
        let driven = drive(false, batches);
        assert_eq!(driven.outcome?, 0);
        assert!(driven.messages.is_empty());
        assert_eq!(driven.grpc.messages, 1000);
        assert_eq!(driven.grpc.message.capacity(), 0);
        assert_eq!(driven.grpc.measure().pushback_ms, None);
        Ok(())
    }

    #[test]
    fn keeps_authentic_grpc_errors_visible() -> Result<(), String> {
        let trailers_only = drive(
            true,
            vec![vec![
                ResponseEvent::Head {
                    status: 200,
                    headers: [
                        grpc_headers(),
                        status("8"),
                        vec![field("grpc-retry-pushback-ms", "40")],
                    ]
                    .concat(),
                },
                ResponseEvent::Trailers(Vec::new()),
                ResponseEvent::End,
            ]],
        );
        assert_eq!(trailers_only.outcome?, 8);
        assert_eq!(trailers_only.grpc.measure().pushback_ms, Some(40));
        assert_eq!(trailers_only.grpc.measure().first_ns, 0);
        let after_message = drive(
            true,
            vec![vec![
                head(),
                ResponseEvent::Data(frame(b"x", 0)),
                ResponseEvent::Trailers(status("13")),
                ResponseEvent::End,
            ]],
        );
        assert_eq!(after_message.outcome?, 13);
        let refused = drive(
            true,
            vec![vec![
                head(),
                ResponseEvent::Trailers(vec![
                    field("grpc-status", "14"),
                    field("grpc-retry-pushback-ms", "-1"),
                ]),
                ResponseEvent::End,
            ]],
        );
        assert_eq!(refused.outcome?, 14);
        assert_eq!(refused.grpc.measure().pushback_ms, Some(-1));
        Ok(())
    }

    #[test]
    fn rejects_streams_that_break_the_grpc_contract() {
        let ok_tail = || vec![ResponseEvent::Trailers(status("0")), ResponseEvent::End];
        let data = |bytes: Vec<u8>| [vec![ResponseEvent::Data(bytes)], ok_tail()].concat();
        let trailers = |fields| vec![ResponseEvent::Trailers(fields), ResponseEvent::End];
        let cases = [
            (
                vec![field("content-type", "text/html")],
                ok_tail(),
                "content_type",
            ),
            (Vec::new(), ok_tail(), "content_type"),
            (
                [grpc_headers(), vec![field("grpc-encoding", "gzip")]].concat(),
                ok_tail(),
                "bad_identity",
            ),
            (grpc_headers(), data(frame(b"x", 1)), "bad_identity"),
            (grpc_headers(), data(frame(b"x", 2)), "bad_frame"),
            (
                grpc_headers(),
                data(vec![0, 0, 0x40, 0, 1]),
                "message_too_large",
            ),
            (
                grpc_headers(),
                data(vec![0, 0, 0, 0, 4, 1]),
                "truncated_frame",
            ),
            (grpc_headers(), data(vec![0, 0]), "truncated_frame"),
            (grpc_headers(), trailers(Vec::new()), "no_grpc_status"),
            (
                [grpc_headers(), status("0")].concat(),
                [
                    vec![ResponseEvent::Data(frame(b"x", 0))],
                    trailers(Vec::new()),
                ]
                .concat(),
                "bad_frame",
            ),
            (grpc_headers(), trailers(status("ok")), "bad_grpc_status"),
            (grpc_headers(), trailers(status("17")), "bad_grpc_status"),
            (
                grpc_headers(),
                [ok_tail(), vec![ResponseEvent::Data(vec![])]].concat(),
                "bhttp",
            ),
            (
                grpc_headers(),
                trailers([status("0"), status("0")].concat()),
                "bad_grpc_status",
            ),
            (
                grpc_headers(),
                trailers(vec![
                    field("grpc-status", "0"),
                    field("grpc-retry-pushback-ms", "later"),
                ]),
                "bad_pushback",
            ),
            (
                grpc_headers(),
                vec![ResponseEvent::Trailers(status("0"))],
                "missing_end",
            ),
            (grpc_headers(), vec![ResponseEvent::End], "no_grpc_status"),
        ];
        for (headers, rest, expected) in cases {
            let events = [
                vec![ResponseEvent::Head {
                    status: 200,
                    headers,
                }],
                rest,
            ]
            .concat();
            assert_eq!(category(events), expected);
        }
        assert_eq!(category(vec![ResponseEvent::End]), "not_response");
    }

    #[test]
    fn a_request_timeout_cuts_a_trickling_body() -> io::Result<()> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let url = format!("http://{}/", listener.local_addr()?);
        let server = thread::spawn(move || -> io::Result<()> {
            let (mut stream, _) = listener.accept()?;
            let _request = stream.read(&mut [0; 1024])?;
            stream.write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n")?;
            for _ in 0..20 {
                stream.write_all(b"1\r\nx\r\n")?;
                thread::sleep(Duration::from_millis(100));
            }
            Ok(())
        });
        let client = http_client().map_err(io::Error::other)?;
        let started = Instant::now();
        let mut response = client
            .get(url)
            .timeout(Duration::from_millis(500))
            .send()
            .map_err(io::Error::other)?;
        let error = loop {
            match response.read(&mut [0; 64]) {
                Ok(0) => return Err(io::Error::other("the body ended")),
                Ok(_) => {}
                Err(error) => break error,
            }
        };
        assert_eq!(read_category(&error), "timeout");
        assert!(started.elapsed() < Duration::from_millis(1500));
        drop(response);
        let _ = server.join();
        Ok(())
    }

    #[test]
    fn maps_library_errors_to_fixed_categories() {
        assert_eq!(decode_category(&OhttpError::Open), "open");
        assert_eq!(decode_category(&OhttpError::Truncated), "truncated");
        assert_eq!(
            decode_category(&OhttpError::TooLarge { max: 1 }),
            "too_large"
        );
        assert_eq!(
            decode_category(&OhttpError::BhttpFormat("x".into())),
            "bhttp"
        );
        assert_eq!(
            decode_category(&OhttpError::Refused { status: 503 }),
            "decode"
        );
        let timed_out = io::Error::new(io::ErrorKind::TimedOut, "x");
        assert_eq!(read_category(&timed_out), "timeout");
        assert_eq!(read_category(&io::Error::other("x")), "transport");
    }

    #[test]
    fn writes_output_lines() -> io::Result<()> {
        let mut out = Vec::new();
        write_message_line(&mut out, 3, 1200, &[0x0a, 0xff])?;
        write_message_line(&mut out, 0, 5, &[])?;
        write_message_line(&mut out, 1, 9, &[0xab; 10_000])?;
        let measure = Measure {
            start_ns: 3,
            head_ns: 10,
            first_ns: 20,
            last_ns: 27,
            max_gap_ns: 7,
            total_ns: 99,
            sealed_bytes: 512,
            grpc_bytes: 14,
            messages: 2,
            pushback_ms: Some(-1),
        };
        write_record(&mut out, 'D', 4, "0", &measure)?;
        write_record(&mut out, 'E', 5, "too_large", &measure)?;
        write_record(&mut out, 'E', 6, "input", &Measure::default())?;
        let text = String::from_utf8(out).map_err(io::Error::other)?;
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines,
            [
                "M 3 1200 0aff".to_owned(),
                "M 0 5 -".to_owned(),
                format!("M 1 9 {}", "ab".repeat(10_000)),
                "D 4 0 3 10 20 27 7 99 512 14 2 -1".to_owned(),
                "E 5 too_large 3 10 20 27 7 99 512 14 2 -1".to_owned(),
                "E 6 input 0 0 0 0 0 0 0 0 0 -".to_owned(),
            ]
        );
        Ok(())
    }

    #[test]
    fn classifies_outer_answers_without_reading_a_body() {
        let classify = |status, content_type| {
            classify_outer_response(
                &OUTER_POLICY,
                &OuterResponse {
                    status,
                    content_type,
                    body: &[],
                },
                0,
            )
        };
        assert_eq!(
            classify(200, Some("message/ohttp-chunked-res")),
            OuterOutcome::Sealed
        );
        assert!(matches!(
            classify(200, Some("text/html")),
            OuterOutcome::WrongMediaType { .. }
        ));
        assert!(matches!(
            classify(204, None),
            OuterOutcome::Refused { status: 204, .. }
        ));
        assert!(matches!(
            classify(302, None),
            OuterOutcome::Refused { status: 302, .. }
        ));
        assert_eq!(classify(400, None), OuterOutcome::RefetchKeyConfig);
    }
}
