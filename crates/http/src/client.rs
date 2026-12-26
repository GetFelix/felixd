//! One exchange over HTTP/1.1, on a connection opened for it and closed
//! after it.
//!
//! The service resolves the host, checks each address, connects to one it
//! checked, and speaks HTTP itself, so nothing on the way follows a redirect,
//! reads a proxy variable, or expands a compressed answer.

use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use felixd_core::web;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, StreamOwned};

use crate::address::{self, Refused};
use crate::config::Range;
use crate::request::Prepared;
use crate::target::Host;

/// The most an answer's head takes.
const MAX_HEAD: usize = 64 << 10;
/// The most headers an answer has.
const MAX_HEADERS: usize = 128;

/// How an exchange ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Ended {
    /// Nothing was sent: refused, or no connection.
    Refused { code: u32, detail: String },
    /// Time ran out before anything was sent.
    NotSent,
    /// The server answered.
    Answered {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
    /// The answer's body is over the bound. `status` is the server's.
    TooLarge { status: u16 },
    /// Some of the request was sent, then the connection was lost or time
    /// ran out.
    Lost { detail: String },
}

/// What an exchange needs beside the call.
pub struct Client {
    pub tls: Arc<ClientConfig>,
    pub cluster: Vec<Range>,
    /// Lets tests call a server on loopback.
    pub loopback: bool,
}

impl Client {
    /// Performs `call`, which may take until `until`.
    pub fn exchange(&self, call: &Prepared, until: Instant, hold: Arc<dyn Send + Sync>) -> Ended {
        let addresses = match self.addresses(call, until, hold) {
            Ok(addresses) => addresses,
            Err(ended) => return ended,
        };
        let mut tcp = None;
        let mut last = None;
        let count = addresses.len() as u32;
        for (tried, address) in addresses.into_iter().enumerate() {
            let Some(left) = until
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
            else {
                return Ended::NotSent;
            };
            // Each address left gets its share of the time, so one that
            // swallows packets leaves time for the next.
            let share = left / (count - tried as u32);
            match TcpStream::connect_timeout(&address, share) {
                Ok(stream) => {
                    tcp = Some(stream);
                    break;
                }
                Err(e) => last = Some(e.kind()),
            }
        }
        let Some(tcp) = tcp else {
            // Out of time with nothing sent is `timeout`, as for any call
            // that never started.
            if last == Some(io::ErrorKind::TimedOut) {
                return Ended::NotSent;
            }
            return Ended::Refused {
                code: web::CONNECT,
                detail: format!(
                    "no connection to {}: {}",
                    call.target.place(),
                    last.map_or_else(String::new, |k| k.to_string())
                ),
            };
        };
        let _ = tcp.set_nodelay(true);
        let timed = Timed { tcp, until };
        if call.target.tls {
            let name = match ServerName::try_from(call.target.host.server_name()) {
                Ok(name) => name,
                Err(_) => {
                    return Ended::Refused {
                        code: web::TLS,
                        detail: "the host is not a name TLS can check".to_owned(),
                    };
                }
            };
            let connection = match ClientConnection::new(self.tls.clone(), name) {
                Ok(c) => c,
                Err(e) => {
                    return Ended::Refused {
                        code: web::TLS,
                        detail: e.to_string(),
                    };
                }
            };
            let mut stream = StreamOwned::new(connection, timed);
            // Finish the handshake before a byte of the request goes, so a
            // failure here is surely before anything was sent.
            while stream.conn.is_handshaking() {
                if let Err(e) = stream.conn.complete_io(&mut stream.sock) {
                    if e.kind() == io::ErrorKind::TimedOut {
                        return Ended::NotSent;
                    }
                    return Ended::Refused {
                        code: web::TLS,
                        detail: format!("the TLS handshake with {}: {e}", call.target.place()),
                    };
                }
            }
            speak(&mut stream, call)
        } else {
            speak(&mut { timed }, call)
        }
    }

    /// The addresses `call`'s host may be reached at, each checked.
    fn addresses(
        &self,
        call: &Prepared,
        until: Instant,
        hold: Arc<dyn Send + Sync>,
    ) -> Result<Vec<SocketAddr>, Ended> {
        let port = call.target.port;
        let found: Vec<IpAddr> = match &call.target.host {
            Host::Ip(ip) => vec![*ip],
            Host::Name(name) => resolve(name, port, until, hold)?,
        };
        let mut allowed = Vec::new();
        let mut refused = None;
        for ip in found {
            match address::check(ip, call.private, &self.cluster) {
                Ok(()) => allowed.push(SocketAddr::new(ip, port)),
                Err(Refused::Loopback) if self.loopback => {
                    allowed.push(SocketAddr::new(ip, port));
                }
                Err(why) => refused = Some(why),
            }
        }
        // One refused address refuses the host: a name that answers with a
        // public and a private address is one a stranger may point inside.
        if let Some(why) = refused {
            return Err(Ended::Refused {
                code: web::ADDRESS,
                detail: format!("{} has a {why} address", call.target.host.server_name()),
            });
        }
        if allowed.is_empty() {
            return Err(Ended::Refused {
                code: web::ADDRESS,
                detail: format!("{} has no address", call.target.host.server_name()),
            });
        }
        Ok(allowed)
    }
}

/// Resolves `name`, giving up at `until`.
fn resolve(
    name: &str,
    port: u16,
    until: Instant,
    hold: Arc<dyn Send + Sync>,
) -> Result<Vec<IpAddr>, Ended> {
    let (send, receive) = mpsc::channel();
    let query = format!("{name}:{port}");
    std::thread::spawn(move || {
        // Keeps the call's place until the resolve ends, so threads left
        // behind by slow resolves still count among the calls at a time.
        let _hold = hold;
        let _ = send.send(
            query
                .to_socket_addrs()
                .map(|a| a.map(|a| a.ip()).collect::<Vec<_>>()),
        );
    });
    let left = until.saturating_duration_since(Instant::now());
    match receive.recv_timeout(left) {
        Ok(Ok(found)) => Ok(found),
        Ok(Err(_)) => Err(Ended::Refused {
            code: web::ADDRESS,
            detail: format!("{name} has no address"),
        }),
        Err(_) => Err(Ended::NotSent),
    }
}

/// Writes the request and reads the answer.
fn speak<S: Read + Write>(stream: &mut S, call: &Prepared) -> Ended {
    let mut head = format!("{} {}", call.method, call.target.path);
    if let Some(query) = &call.query {
        head.push('?');
        head.push_str(query);
    }
    head.push_str(" HTTP/1.1\r\n");
    head.push_str(&format!("host: {}\r\n", call.target.authority));
    head.push_str("connection: close\r\n");
    if !(call.method == "GET" || call.method == "HEAD") || !call.body.is_empty() {
        head.push_str(&format!("content-length: {}\r\n", call.body.len()));
    }
    for (name, value) in &call.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let mut request = head.into_bytes();
    request.extend_from_slice(&call.body);
    if let Err(e) = stream.write_all(&request).and_then(|()| stream.flush()) {
        return Ended::Lost {
            detail: format!("sending: {}", e.kind()),
        };
    }
    read_answer(stream, call)
}

fn read_answer<S: Read>(stream: &mut S, call: &Prepared) -> Ended {
    let lost = |e: io::Error| Ended::Lost {
        detail: format!("reading the answer: {}", e.kind()),
    };
    let mut buffer = Vec::with_capacity(8 << 10);
    loop {
        // Read the head, skipping informational answers such as 103.
        let (status, headers, used) = loop {
            let mut parsed = [httparse::EMPTY_HEADER; MAX_HEADERS];
            let mut response = httparse::Response::new(&mut parsed);
            match response.parse(&buffer) {
                Ok(httparse::Status::Complete(used)) => {
                    let status = response.code.unwrap_or(0);
                    let headers: Vec<(String, String)> = response
                        .headers
                        .iter()
                        .map(|h| {
                            (
                                h.name.to_ascii_lowercase(),
                                String::from_utf8_lossy(h.value).into_owned(),
                            )
                        })
                        .collect();
                    break (status, headers, used);
                }
                Ok(httparse::Status::Partial) if buffer.len() < MAX_HEAD => {
                    if let Err(e) = fill(stream, &mut buffer) {
                        return lost(e);
                    }
                }
                Ok(httparse::Status::Partial) => {
                    return Ended::Lost {
                        detail: "an answer's head over 64 KiB".to_owned(),
                    };
                }
                Err(e) => {
                    return Ended::Lost {
                        detail: format!("an answer that isn't HTTP: {e}"),
                    };
                }
            }
        };
        buffer.drain(..used);
        if (100..200).contains(&status) && status != 101 {
            continue;
        }
        let no_body = call.method == "HEAD" || status == 204 || status == 304 || status < 200;
        let body = if no_body {
            Vec::new()
        } else {
            let chunked = headers.iter().any(|(n, v)| {
                n == "transfer-encoding" && v.to_ascii_lowercase().contains("chunked")
            });
            let mut lengths = headers
                .iter()
                .filter(|(n, _)| n == "content-length")
                .map(|(_, v)| v.trim());
            let first = lengths.next();
            if first.is_some_and(|first| lengths.any(|other| other != first)) {
                return Ended::Lost {
                    detail: "an answer with two content-lengths that differ".to_owned(),
                };
            }
            let length = first.map(|v| {
                if v.bytes().all(|b| b.is_ascii_digit()) {
                    v.parse::<u64>()
                } else {
                    "x".parse::<u64>()
                }
            });
            let read = if chunked {
                read_chunked(stream, buffer, call.max_bytes)
            } else {
                match length {
                    Some(Ok(length)) => read_length(stream, buffer, length, call.max_bytes),
                    Some(Err(_)) => {
                        return Ended::Lost {
                            detail: "an answer with a content-length that isn't a number"
                                .to_owned(),
                        };
                    }
                    None => read_to_close(stream, buffer, call.max_bytes),
                }
            };
            match read {
                Ok(Some(body)) => body,
                Ok(None) => return Ended::TooLarge { status },
                Err(e) => return lost(e),
            }
        };
        return Ended::Answered {
            status,
            headers,
            body,
        };
    }
}

/// Reads more into `buffer`; the end of the stream is an error.
fn fill<S: Read>(stream: &mut S, buffer: &mut Vec<u8>) -> io::Result<()> {
    let mut chunk = [0; 8192];
    let n = stream.read(&mut chunk)?;
    if n == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    buffer.extend_from_slice(&chunk[..n]);
    Ok(())
}

fn read_length<S: Read>(
    stream: &mut S,
    mut body: Vec<u8>,
    length: u64,
    max: u64,
) -> io::Result<Option<Vec<u8>>> {
    if length > max {
        return Ok(None);
    }
    while (body.len() as u64) < length {
        fill(stream, &mut body)?;
    }
    body.truncate(length as usize);
    Ok(Some(body))
}

fn read_to_close<S: Read>(
    stream: &mut S,
    mut body: Vec<u8>,
    max: u64,
) -> io::Result<Option<Vec<u8>>> {
    loop {
        if body.len() as u64 > max {
            return Ok(None);
        }
        let mut chunk = [0; 8192];
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(Some(body)),
            Ok(n) => body.extend_from_slice(&chunk[..n]),
            // Over TLS a body read to the close is whole only with
            // close_notify, which reads as the end above. A close without it
            // (UnexpectedEof) can be anyone on the path cutting it (RFC 9112,
            // 9.8), so it is lost, not ended.
            Err(e) => return Err(e),
        }
    }
}

fn read_chunked<S: Read>(
    stream: &mut S,
    mut raw: Vec<u8>,
    max: u64,
) -> io::Result<Option<Vec<u8>>> {
    let mut body = Vec::new();
    loop {
        let line = loop {
            if let Some(at) = raw.windows(2).position(|w| w == b"\r\n") {
                let line = String::from_utf8_lossy(&raw[..at]).into_owned();
                raw.drain(..at + 2);
                break line;
            }
            if raw.len() > 4096 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a chunk size line",
                ));
            }
            fill(stream, &mut raw)?;
        };
        let size = line.split(';').next().unwrap_or("").trim();
        if size.is_empty() || size.len() > 15 || !size.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "a chunk size"));
        }
        let size = u64::from_str_radix(size, 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "a chunk size"))?;
        if size == 0 {
            // Trailers are read and dropped.
            loop {
                if let Some(at) = raw.windows(2).position(|w| w == b"\r\n") {
                    let empty = at == 0;
                    raw.drain(..at + 2);
                    if empty {
                        return Ok(Some(body));
                    }
                    continue;
                }
                if raw.len() > MAX_HEAD {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "trailers"));
                }
                fill(stream, &mut raw)?;
            }
        }
        if (body.len() as u64)
            .checked_add(size)
            .is_none_or(|all| all > max)
        {
            return Ok(None);
        }
        while (raw.len() as u64) < size + 2 {
            fill(stream, &mut raw)?;
        }
        body.extend_from_slice(&raw[..size as usize]);
        if &raw[size as usize..size as usize + 2] != b"\r\n" {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "a chunk's end"));
        }
        raw.drain(..size as usize + 2);
    }
}

/// A connection that gives up at `until`: every read and write is bounded by
/// the time left.
struct Timed {
    tcp: TcpStream,
    until: Instant,
}

impl Timed {
    fn left(&self) -> io::Result<Duration> {
        self.until
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| io::ErrorKind::TimedOut.into())
    }
}

impl Read for Timed {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = self.left()?;
        self.tcp.set_read_timeout(Some(left))?;
        self.tcp.read(buf).map_err(timed_out)
    }
}

impl Write for Timed {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let left = self.left()?;
        self.tcp.set_write_timeout(Some(left))?;
        self.tcp.write(buf).map_err(timed_out)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.tcp.flush()
    }
}

/// A socket timeout reads as `WouldBlock` on some systems.
fn timed_out(e: io::Error) -> io::Error {
    if e.kind() == io::ErrorKind::WouldBlock {
        io::ErrorKind::TimedOut.into()
    } else {
        e
    }
}
