//! TLS on the client port and between the nodes of a cluster: rustls with the `ring` provider (both are in the tree
//! for the object stores), TLS 1.2 and 1.3, certificates from PEM files that are read again when they change.
use crate::http::Sock;
use crate::settings::{Error, TlsConfig};
use rdb_common::log::{Level, Module};
use rdb_common::sync::{Arc, Mutex, RwLock};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig, ServerConnection};
use std::io::{ErrorKind, Read, Write};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// How often the files are looked at for a change.
const RELOAD_EVERY: Duration = Duration::from_secs(10);
/// A handshake takes at most this long (or the header timeout of the HTTP layer, if that is shorter).
pub const HANDSHAKE: Duration = Duration::from_secs(10);

/// The contents of the files, as read together.
#[derive(Clone, Default, PartialEq)]
struct Files {
    cert: Vec<u8>,
    key: Vec<u8>,
    client_ca: Option<Vec<u8>>,
    ca: Option<Vec<u8>>,
}

impl Files {
    fn read(c: &TlsConfig) -> Result<Files, String> {
        let read = |what: &str, p: &Path| {
            std::fs::read(p).map_err(|e| format!("TLS: cannot read the {what} file [{}]: {e}", p.display()))
        };
        Ok(Files {
            cert: read("certificate", &c.cert)?,
            key: read("key", &c.key)?,
            client_ca: c.client_ca.as_deref().map(|p| read("client CA", p)).transpose()?,
            ca: c.ca.as_deref().map(|p| read("CA", p)).transpose()?,
        })
    }
}

/// What is in use; replaced as a whole when the files change.
struct Active {
    server: Arc<ServerConfig>,
    /// for connections to the other nodes
    client: Option<Arc<ClientConfig>>,
    /// the end of the certificate, in seconds since 1970
    until: i64,
    /// what `_ssl/certificates` tells of the files
    shown: serde_json::Value,
}

/// The end of the certificate that is in use; 0: there is none.
static EXPIRES: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

pub(crate) fn expires() -> Option<i64> {
    Some(EXPIRES.load(std::sync::atomic::Ordering::Relaxed)).filter(|t| *t != 0)
}

static SHOWN: Mutex<serde_json::Value> = Mutex::new(serde_json::Value::Null);

/// `GET /_ssl/certificates`: those in use.
pub(crate) fn listed() -> serde_json::Value {
    match &*SHOWN.lock().unwrap_or_else(|p| p.into_inner()) {
        serde_json::Value::Null => serde_json::json!([]),
        all => all.clone(),
    }
}

const DAY: i64 = 86_400;
/// So long before the end of a certificate it is told each day.
const WARNED: i64 = 14 * DAY;

/// The TLS side of a server.
pub struct Tls {
    conf: TlsConfig,
    active: RwLock<Active>,
}

/// The server of this process, if its nodes talk TLS to each other.
static PEERS: RwLock<Option<Arc<Tls>>> = RwLock::new(None);

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn certificates(pem: &[u8], what: &str, path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let l: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(pem).collect();
    let l = l.map_err(|e| format!("TLS: the {what} file [{}] is not valid PEM: {e}", path.display()))?;
    if l.is_empty() {
        return Err(format!(
            "TLS: the {what} file [{}] holds no certificate in PEM format",
            path.display()
        ));
    }
    Ok(l)
}

fn roots(pem: &[u8], what: &str, path: &Path) -> Result<RootCertStore, String> {
    let mut store = RootCertStore::empty();
    for c in certificates(pem, what, path)? {
        store
            .add(c)
            .map_err(|e| format!("TLS: a certificate of the {what} file [{}]: {e}", path.display()))?;
    }
    Ok(store)
}

/// For connections to servers whose certificates one of the authorities in the PEM file `ca` has signed.
pub(crate) fn trusting(ca: &Path) -> Result<Arc<ClientConfig>, String> {
    let pem = std::fs::read(ca).map_err(|e| format!("TLS: cannot read the CA file [{}]: {e}", ca.display()))?;
    let builder = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS: {e}"))?;
    let conf = builder
        .with_root_certificates(roots(&pem, "CA", ca)?)
        .with_no_client_auth();
    Ok(Arc::new(conf))
}

/// One DER element: its tag, its contents and what follows it.
fn der(b: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, b) = b.split_first()?;
    let (&first, mut b) = b.split_first()?;
    let mut len = first as usize;
    if first >= 0x80 {
        let n = (first & 0x7f) as usize;
        if n == 0 || n > 4 || b.len() < n {
            return None;
        }
        len = b[..n].iter().fold(0, |a, &x| (a << 8) | x as usize);
        b = &b[n..];
    }
    (b.len() >= len).then(|| (tag, &b[..len], &b[len..]))
}

/// Seconds since 1970 of an ASN.1 time (`YYMMDDHHMMSSZ` or `YYYYMMDDHHMMSSZ`).
fn asn1_time(tag: u8, text: &[u8]) -> Option<i64> {
    let digits = text.strip_suffix(b"Z")?;
    let full = match (tag, digits.len()) {
        // (RFC 5280: two-digit years are 1950 to 2049)
        (0x17, 12) if digits[0] >= b'5' => [b"19", digits].concat(),
        (0x17, 12) => [b"20", digits].concat(),
        (0x18, 14) => digits.to_vec(),
        _ => return None,
    };
    if !full.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n = |a: usize, b: usize| full[a..b].iter().fold(0i64, |v, c| v * 10 + (c - b'0') as i64);
    let (y, m, d) = (n(0, 4), n(4, 6), n(6, 8));
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    // days since 1970 of a date of the Gregorian calendar (the year starts in March)
    let (y, m) = if m <= 2 { (y - 1, m + 9) } else { (y, m - 3) };
    let days = y * 365 + y.div_euclid(4) - y.div_euclid(100) + y.div_euclid(400) + (m * 153 + 2) / 5 + d - 1 - 719_468;
    Some(days * 86_400 + n(8, 10) * 3600 + n(10, 12) * 60 + n(12, 14))
}

/// The first and the last second a certificate is valid.
fn validity(cert: &[u8]) -> Option<(i64, i64)> {
    let (0x30, cert, _) = der(cert)? else { return None };
    let (0x30, mut tbs, _) = der(cert)? else { return None };
    // version (optional), serial number, signature algorithm, issuer
    if tbs.first() == Some(&0xa0) {
        tbs = der(tbs)?.2;
    }
    for _ in 0..3 {
        tbs = der(tbs)?.2;
    }
    let (0x30, times, _) = der(tbs)? else { return None };
    let (tag, from, rest) = der(times)?;
    let (tag2, to, _) = der(rest)?;
    Some((asn1_time(tag, from)?, asn1_time(tag2, to)?))
}

/// A name of a certificate as Java writes it: the last part first.
fn distinguished(name: &[u8]) -> Option<String> {
    let (mut parts, mut rest) = (Vec::new(), name);
    while !rest.is_empty() {
        let (0x31, mut set, after) = der(rest)? else {
            return None;
        };
        rest = after;
        let mut of_set = Vec::new();
        while !set.is_empty() {
            let (0x30, pair, after) = der(set)? else { return None };
            set = after;
            let (0x06, id, value) = der(pair)? else { return None };
            let (tag, value, _) = der(value)?;
            let value = match tag {
                // (of two bytes a character)
                0x1e => char::decode_utf16(
                    value
                        .chunks(2)
                        .map(|c| c.iter().fold(0, |a, &b| (a << 8) | u16::from(b))),
                )
                .map(|c| c.unwrap_or(char::REPLACEMENT_CHARACTER))
                .collect(),
                _ => String::from_utf8_lossy(value).into_owned(),
            };
            let key = match id {
                [0x55, 4, 3] => "CN".to_string(),
                [0x55, 4, 4] => "SURNAME".into(),
                [0x55, 4, 5] => "SERIALNUMBER".into(),
                [0x55, 4, 6] => "C".into(),
                [0x55, 4, 7] => "L".into(),
                [0x55, 4, 8] => "ST".into(),
                [0x55, 4, 9] => "STREET".into(),
                [0x55, 4, 10] => "O".into(),
                [0x55, 4, 11] => "OU".into(),
                [0x55, 4, 12] => "T".into(),
                [0x55, 4, 42] => "GIVENNAME".into(),
                [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 1, 9, 1] => "EMAILADDRESS".into(),
                [0x09, 0x92, 0x26, 0x89, 0x93, 0xf2, 0x2c, 0x64, 1, 25] => "DC".into(),
                [0x09, 0x92, 0x26, 0x89, 0x93, 0xf2, 0x2c, 0x64, 1, 1] => "UID".into(),
                other => format!("OID.{}", oid(other)),
            };
            let quoted = value.contains([',', '+', '=', '\n', '<', '>', '#', ';', '\\', '"'])
                || value.starts_with(' ')
                || value.ends_with(' ');
            of_set.push(match quoted {
                true => format!("{key}=\"{}\"", value.replace('\\', r"\\").replace('"', "\\\"")),
                false => format!("{key}={value}"),
            });
        }
        parts.push(of_set.join(" + "));
    }
    parts.reverse();
    Some(parts.join(", "))
}

/// An object identifier as numbers with dots.
fn oid(id: &[u8]) -> String {
    let (mut out, mut n, mut first) = (String::new(), 0u64, true);
    for b in id {
        n = (n << 7) | u64::from(b & 0x7f);
        if b & 0x80 != 0 {
            continue;
        }
        match std::mem::take(&mut first) {
            true => {
                let a = (n / 40).min(2);
                out = format!("{a}.{}", n - a * 40);
            }
            false => out.push_str(&format!(".{n}")),
        }
        n = 0;
    }
    out
}

/// What is told of the certificates of a file; `key`: whether the first one comes with its key.
fn shown(path: &Path, pem: &[u8], key: bool) -> Vec<serde_json::Value> {
    let of = |i: usize, cert: &[u8]| {
        let (0x30, whole, _) = der(cert)? else { return None };
        let (0x30, mut tbs, _) = der(whole)? else { return None };
        if tbs.first() == Some(&0xa0) {
            tbs = der(tbs)?.2;
        }
        let (0x02, serial, rest) = der(tbs)? else { return None };
        let (_, _, rest) = der(rest)?;
        let (0x30, issuer, rest) = der(rest)? else { return None };
        let (_, _, rest) = der(rest)?;
        let (0x30, subject, _) = der(rest)? else { return None };
        let serial = crate::s3::hex(serial);
        let until = validity(cert)?.1;
        Some(serde_json::json!({
            "path": path.display().to_string(),
            "format": "PEM",
            "alias": null,
            "subject_dn": distinguished(subject)?,
            "serial_number": match serial.trim_start_matches('0') { "" => "0", s => s },
            "has_private_key": key && i == 0,
            "expiry": crate::datemath::format_date(None, until * 1000, &crate::tz::Zone::UTC),
            "issuer": distinguished(issuer)?,
        }))
    };
    let all = certificates(pem, "", path).unwrap_or_default();
    all.iter().enumerate().filter_map(|(i, c)| of(i, c)).collect()
}

/// Why files cannot be used.
struct Unusable {
    why: String,
    /// The certificate is not of this time but of that: the same files are good then.
    valid: Option<(i64, i64)>,
}

impl From<String> for Unusable {
    fn from(why: String) -> Unusable {
        Unusable { why, valid: None }
    }
}

fn now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| d.as_secs() as i64)
}

fn build(conf: &TlsConfig, f: &Files) -> Result<Active, Unusable> {
    let chain = certificates(&f.cert, "certificate", &conf.cert)?;
    let key = PrivateKeyDer::from_pem_slice(&f.key).map_err(|e| {
        // (`BEGIN ENCRYPTED PRIVATE KEY`, or `Proc-Type: 4,ENCRYPTED` of OpenSSL)
        let encrypted = f.key.windows(9).any(|w| w == b"ENCRYPTED");
        let why = match e {
            _ if encrypted => "the key is encrypted: store it without a passphrase".to_string(),
            rustls::pki_types::pem::Error::NoItemsFound => "it holds no private key in PEM format".into(),
            // (the parser's messages quote markers of the file, never key material)
            e => format!("not valid PEM: {e}"),
        };
        format!("TLS: the key file [{}]: {why}", conf.key.display())
    })?;
    let path = conf.cert.display();
    let (from, to) = validity(&chain[0]).ok_or_else(|| format!("TLS: the certificate [{path}] is malformed"))?;
    let now = now();
    if !(from..=to).contains(&now) {
        let how = if now > to { "has expired" } else { "is not valid yet" };
        return Err(Unusable {
            why: format!("TLS: the certificate [{path}] {how}"),
            valid: Some((from, to)),
        });
    }
    let fail = |e: rustls::Error| match e {
        rustls::Error::InconsistentKeys(_) => format!(
            "TLS: the key [{}] does not belong to the certificate [{path}]",
            conf.key.display()
        ),
        e => format!("TLS: certificate [{path}], key [{}]: {e}", conf.key.display()),
    };
    let builder = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(fail)?;
    let builder = match (&f.client_ca, &conf.client_ca) {
        (Some(pem), Some(path)) => {
            let store = Arc::new(roots(pem, "client CA", path)?);
            let verifier = WebPkiClientVerifier::builder_with_provider(store, provider())
                .build()
                .map_err(|e| format!("TLS: the client CA file [{}]: {e}", path.display()))?;
            builder.with_client_cert_verifier(verifier)
        }
        _ => builder.with_no_client_auth(),
    };
    let mut shown = shown(&conf.cert, &f.cert, true);
    for (pem, path) in [(&f.client_ca, &conf.client_ca), (&f.ca, &conf.ca)] {
        if let (Some(pem), Some(path)) = (pem, path) {
            shown.extend(self::shown(path, pem, false));
        }
    }
    let shown = serde_json::Value::Array(shown);
    let mut server = builder.with_single_cert(chain.clone(), key.clone_key()).map_err(fail)?;
    server.alpn_protocols = vec![b"http/1.1".to_vec(), b"http/1.0".to_vec()];
    // sessions are resumed by tickets: clients that connect for every request skip most of the handshake
    if f.client_ca.is_none() {
        server.ticketer = rustls::crypto::ring::Ticketer::new().map_err(fail)?;
    } else {
        // (but the certificate of a client is looked at in a whole handshake only: it may have expired since)
        server.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        server.send_tls13_tickets = 0;
    }
    let client = match (&f.ca, &conf.ca) {
        (Some(pem), Some(path)) => Some(Arc::new(
            ClientConfig::builder_with_provider(provider())
                .with_safe_default_protocol_versions()
                .map_err(fail)?
                .with_root_certificates(roots(pem, "CA", path)?)
                .with_client_auth_cert(chain, key)
                .map_err(fail)?,
        )),
        _ => None,
    };
    Ok(Active {
        server: Arc::new(server),
        client,
        until: to,
        shown,
    })
}

impl Tls {
    /// Reads and checks the files.
    fn load(conf: TlsConfig) -> Result<(Tls, Seen), String> {
        let files = Files::read(&conf)?;
        let active = RwLock::new(build(&conf, &files).map_err(|e| e.why)?);
        Ok((Tls { conf, active }, Seen { files, valid: None }))
    }

    fn server(&self) -> Arc<ServerConfig> {
        self.active.read().unwrap_or_else(|p| p.into_inner()).server.clone()
    }

    fn client(&self) -> Option<Arc<ClientConfig>> {
        self.active.read().unwrap_or_else(|p| p.into_inner()).client.clone()
    }

    /// What is to be said of the end of the certificate; `told`: when it was said last.
    fn ending(&self, told: &mut i64, now: i64) -> Option<String> {
        let active = self.active.read().unwrap_or_else(|p| p.into_inner());
        let until = active.until;
        *SHOWN.lock().unwrap_or_else(|p| p.into_inner()) = active.shown.clone();
        drop(active);
        EXPIRES.store(until, std::sync::atomic::Ordering::Relaxed);
        if until - now > WARNED || now - *told < DAY {
            return None;
        }
        *told = now;
        Some(match until - now {
            left if left < 0 => "the TLS certificate has expired: clients refuse it".into(),
            left => format!("the TLS certificate expires in {} days", left / DAY),
        })
    }

    /// Looks at the files once: `seen` is what they held the last time. New connections use the new files; what
    /// cannot be used is reported once and leaves the old ones in force.
    fn refresh(&self, seen: &mut Seen) {
        let files = match Files::read(&self.conf) {
            // (a certificate that came before its time, or before the clock was set right, is tried again in its time)
            Ok(f) if f == seen.files && !seen.valid.is_some_and(|(from, to)| (from..=to).contains(&now())) => return,
            Ok(f) => f,
            Err(e) => {
                // (an empty `seen` differs from every readable state: the next good read is taken)
                if seen.files != Files::default() {
                    rdb_common::log!(Module::Core, Level::Warn, "TLS files not reloaded, the old ones stay in use"; error = e.as_str());
                    *seen = Seen::default();
                }
                return;
            }
        };
        seen.valid = None;
        match build(&self.conf, &files) {
            Ok(a) => {
                *self.active.write().unwrap_or_else(|p| p.into_inner()) = a;
                rdb_common::log!(Module::Core, Level::Info, "TLS files reloaded"; cert = self.conf.cert.display().to_string().as_str());
            }
            Err(e) => {
                rdb_common::log!(Module::Core, Level::Warn, "TLS files not reloaded, the old ones stay in use"; error = e.why.as_str());
                seen.valid = e.valid;
            }
        }
        seen.files = files;
    }
}

/// What the files held the last time.
#[derive(Default)]
struct Seen {
    files: Files,
    /// see [`Unusable`]: they were not taken, and will be then
    valid: Option<(i64, i64)>,
}

/// The work of the thread that follows changes of the files.
pub struct Follower {
    tls: Arc<Tls>,
    seen: Seen,
}

impl Follower {
    pub fn run(mut self, stop: &AtomicBool) {
        let mut told = 0;
        loop {
            if let Some(what) = self.tls.ending(&mut told, now()) {
                rdb_common::log!(Module::Core, Level::Warn, what.as_str(); cert = self.tls.conf.cert.display().to_string().as_str());
            }
            if crate::embed::nap(RELOAD_EVERY, stop) {
                return;
            }
            self.tls.refresh(&mut self.seen);
        }
    }
}

/// The TLS side of a server started with `conf`: the files are read and checked.
pub fn start(conf: Option<&TlsConfig>, cluster: bool) -> Result<Option<(Arc<Tls>, Follower)>, Error> {
    *PEERS.write().unwrap_or_else(|p| p.into_inner()) = None;
    let Some(conf) = conf else { return Ok(None) };
    if cluster && conf.ca.is_none() {
        return Err(Error::Config(
            "TLS in cluster mode needs the authority that signed the certificates of the nodes: set --tls-ca \
             (RYNTAR_TLS_CA)"
                .into(),
        ));
    }
    let (tls, seen) = Tls::load(conf.clone()).map_err(Error::Config)?;
    let tls = Arc::new(tls);
    if cluster {
        *PEERS.write().unwrap_or_else(|p| p.into_inner()) = Some(tls.clone());
    }
    let follower = Follower { tls: tls.clone(), seen };
    Ok(Some((tls, follower)))
}

fn peers() -> Option<Arc<Tls>> {
    PEERS.read().unwrap_or_else(|p| p.into_inner()).clone()
}

/// Whether nodes speak TLS to each other.
pub fn on() -> bool {
    peers().is_some()
}

/// The URL of `path` on the node `addr`.
pub fn peer_url(addr: &str, path: &str) -> String {
    let scheme = if peers().is_some() { "https" } else { "http" };
    format!("{scheme}://{addr}{path}")
}

/// An agent for node-to-node requests: with TLS on it trusts the authority of `--tls-ca` only and shows the
/// certificate of this node.
pub fn peer_agent(b: ureq::AgentBuilder) -> ureq::AgentBuilder {
    struct Connector(Arc<Tls>);
    impl ureq::TlsConnector for Connector {
        fn connect(&self, name: &str, io: Box<dyn ureq::ReadWrite>) -> Result<Box<dyn ureq::ReadWrite>, ureq::Error> {
            match self.0.client() {
                Some(c) => c.connect(name, io),
                None => Err(std::io::Error::other("no authority for node-to-node TLS").into()),
            }
        }
    }
    match peers() {
        Some(t) => b.tls_connector(Arc::new(Connector(t))),
        None => b,
    }
}

/// A connection of a client. Reads take one read of the socket at most, so that the caller sees the clock between
/// them whatever the client sends; a timeout of the socket surfaces as it is, and the read can be repeated.
pub struct Conn {
    sock: Sock,
    /// what came of the socket, from `at` to `end` not taken yet
    buf: Box<[u8]>,
    at: usize,
    end: usize,
    tls: ServerConnection,
}

impl Conn {
    /// Completes the handshake until `deadline`, unless `closing` says that the server goes down.
    pub fn accept(sock: Sock, tls: &Tls, deadline: Instant, closing: &dyn Fn() -> bool) -> std::io::Result<Conn> {
        let mut c = Conn {
            sock,
            buf: vec![0; 32 << 10].into_boxed_slice(),
            at: 0,
            end: 0,
            tls: ServerConnection::new(tls.server()).map_err(std::io::Error::other)?,
        };
        loop {
            c.send()?;
            if !c.tls.is_handshaking() {
                return Ok(c);
            }
            match c.receive() {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(_) => {}
                Err(e) if timed_out(&e) => {}
                Err(e) => return Err(e),
            }
            if Instant::now() >= deadline || closing() {
                return Err(ErrorKind::TimedOut.into());
            }
        }
    }

    /// Writes what the protocol has to send.
    /// (A client that takes a few bytes now and then does not keep what there is for long.)
    fn send(&mut self) -> std::io::Result<()> {
        let end = Instant::now() + std::time::Duration::from_secs(60);
        while self.tls.wants_write() {
            if self.tls.write_tls(&mut self.sock)? == 0 {
                return Err(ErrorKind::WriteZero.into());
            }
            if Instant::now() > end {
                return Err(ErrorKind::TimedOut.into());
            }
        }
        Ok(())
    }

    /// Takes in what one read of the socket gives; 0 at its end.
    fn receive(&mut self) -> std::io::Result<usize> {
        while self.at == self.end {
            match self.sock.read(&mut self.buf) {
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                // (it has to know: without a word of the client that this is the end, reading is an error from now on.
                // Else nothing would block any more, and nothing come)
                Ok(0) => return self.tls.read_tls(&mut std::io::empty()),
                r => (self.at, self.end) = (0, r?),
            }
        }
        let mut left = &self.buf[self.at..self.end];
        let n = self.tls.read_tls(&mut left)?;
        self.at = self.end - left.len();
        if let Err(e) = self.tls.process_new_packets() {
            // the alert that says why
            let _ = self.send();
            return Err(std::io::Error::new(ErrorKind::InvalidData, e));
        }
        Ok(n)
    }
}

fn timed_out(e: &std::io::Error) -> bool {
    matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

impl crate::http::Slim for Conn {
    fn slim(&mut self) {
        if self.at == self.end {
            rdb_common::thread::shed(&mut self.buf);
        }
    }

    fn last(&mut self, wait: Duration) {
        self.tls.send_close_notify();
        let _ = self.send();
        self.sock.last(wait);
    }
}

impl Read for Conn {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            match self.tls.reader().read(buf) {
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                r => return r,
            }
            // (key updates are answered here)
            self.send()?;
            let more = self.at < self.end;
            self.receive()?;
            if !more {
                // after a read of the socket the caller looks at the clock, if there is nothing for it yet
                return match self.tls.reader().read(buf) {
                    Err(e) if e.kind() == ErrorKind::WouldBlock && self.at < self.end => continue,
                    r => r,
                };
            }
        }
    }
}

impl Write for Conn {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.tls.writer().write(buf)?;
        self.send()?;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.send()
    }
}

impl Drop for Conn {
    /// Tells the client that nothing was cut off.
    fn drop(&mut self) {
        let _ = self.sock.set_write_timeout(Some(Duration::from_millis(500)));
        self.tls.send_close_notify();
        let _ = self.send();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::{self, Gate, Handler, Limits, Request, Response};
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::path::PathBuf;

    struct Ca(rcgen::Certificate, KeyPair);

    fn ca() -> Ca {
        let key = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec![]).unwrap();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        Ca(p.self_signed(&key).unwrap(), key)
    }

    /// A certificate for `localhost` and its key, in PEM.
    fn leaf(ca: &Ca, years: (i32, i32)) -> (String, String) {
        let key = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec!["localhost".into()]).unwrap();
        p.not_before = rcgen::date_time_ymd(years.0, 1, 1);
        p.not_after = rcgen::date_time_ymd(years.1, 1, 1);
        (p.signed_by(&key, &ca.0, &ca.1).unwrap().pem(), key.serialize_pem())
    }

    struct Dir(PathBuf);

    impl Dir {
        fn new(name: &str) -> Dir {
            let d = std::env::temp_dir().join(format!("ryntar-tls-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&d);
            std::fs::create_dir_all(&d).unwrap();
            Dir(d)
        }
        fn put(&self, name: &str, text: &str) -> PathBuf {
            let p = self.0.join(name);
            std::fs::write(&p, text).unwrap();
            p
        }
        fn pair(&self, pair: &(String, String)) -> TlsConfig {
            TlsConfig {
                cert: self.put("cert.pem", &pair.0),
                key: self.put("key.pem", &pair.1),
                ..TlsConfig::default()
            }
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct Srv {
        addr: SocketAddr,
        stop: Arc<AtomicBool>,
        gate: Arc<Gate>,
    }

    impl Drop for Srv {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            self.gate.close();
        }
    }

    fn serve(tls: Arc<Tls>, limits: Limits) -> Srv {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.set_nonblocking(true).unwrap();
        let addr = l.local_addr().unwrap();
        let handler: Handler = Arc::new(|r: &Request| Response::text(200, format!("{} {}", r.path, r.body.len())));
        let (gate, stop) = (Gate::new(limits), Arc::new(AtomicBool::new(false)));
        let (g, s) = (gate.clone(), stop.clone());
        rdb_common::thread::spawn(move || http::serve(l, Some(tls), handler, g, s));
        Srv { addr, stop, gate }
    }

    type Client = rustls::StreamOwned<rustls::ClientConnection, TcpStream>;

    fn connect(
        addr: SocketAddr,
        ca: &Ca,
        versions: &[&'static rustls::SupportedProtocolVersion],
        own: Option<&(String, String)>,
    ) -> Client {
        let mut store = RootCertStore::empty();
        store.add(ca.0.der().clone()).unwrap();
        let b = ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(store);
        let c = match own {
            None => b.with_no_client_auth(),
            Some((cert, key)) => b
                .with_client_auth_cert(
                    certificates(cert.as_bytes(), "test", Path::new("")).unwrap(),
                    PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap(),
                )
                .unwrap(),
        };
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let name = "localhost".try_into().unwrap();
        rustls::StreamOwned::new(rustls::ClientConnection::new(Arc::new(c), name).unwrap(), s)
    }

    fn ask(c: &mut Client, body: usize) -> std::io::Result<String> {
        let head = format!("POST /a HTTP/1.1\r\nContent-Length: {body}\r\nConnection: close\r\n\r\n");
        c.write_all(head.as_bytes())?;
        c.write_all(&vec![b'x'; body])?;
        let mut out = String::new();
        // (fails without the close_notify of the server)
        c.read_to_string(&mut out)?;
        Ok(out)
    }

    #[test]
    fn a_client_that_is_gone_without_a_word_leaves_no_thread_behind() {
        let (ca, d) = (ca(), Dir::new("gone"));
        let tls = Arc::new(Tls::load(d.pair(&leaf(&ca, (2020, 2090)))).unwrap().0);
        let s = serve(tls, Limits::default());
        for half in ["", "POST /a HTTP/1.1\r\nContent-Length: 9\r\n\r\nx"] {
            let mut c = connect(s.addr, &ca, BOTH, None);
            c.write_all(b"GET /a HTTP/1.1\r\n\r\n").unwrap();
            let mut said = [0u8; 12];
            c.read_exact(&mut said).unwrap();
            assert_eq!(&said, b"HTTP/1.1 200");
            c.write_all(half.as_bytes()).unwrap();
            // (its end without the message of TLS that says so; the answer to that is the end of the server)
            c.sock.shutdown(std::net::Shutdown::Write).unwrap();
            c.sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut rest = Vec::new();
            c.sock.read_to_end(&mut rest).expect("the server goes on with it");
        }
    }

    const BOTH: &[&rustls::SupportedProtocolVersion] = &[&rustls::version::TLS12, &rustls::version::TLS13];

    #[test]
    fn requests_in_both_versions() {
        let (ca, d) = (ca(), Dir::new("versions"));
        let tls = Arc::new(Tls::load(d.pair(&leaf(&ca, (2020, 2090)))).unwrap().0);
        let s = serve(tls, Limits::default());
        for v in BOTH {
            let mut c = connect(s.addr, &ca, &[v], None);
            let out = ask(&mut c, 3 << 20).unwrap();
            assert!(out.starts_with("HTTP/1.1 200") && out.ends_with("/a 3145728"), "{out}");
            assert_eq!(c.conn.protocol_version(), Some(v.version));
        }
        // another authority, and a client that speaks no TLS
        assert!(ask(&mut connect(s.addr, &self::ca(), BOTH, None), 1).is_err());
        let mut c = TcpStream::connect(s.addr).unwrap();
        c.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
        let mut out = Vec::new();
        let _ = c.read_to_end(&mut out);
        assert!(!out.starts_with(b"HTTP"));
    }

    #[test]
    fn client_certificates() {
        let (ca, clients, d) = (ca(), self::ca(), Dir::new("clients"));
        let mut conf = d.pair(&leaf(&ca, (2020, 2090)));
        conf.client_ca = Some(d.put("clients.pem", &clients.0.pem()));
        let s = serve(Arc::new(Tls::load(conf).unwrap().0), Limits::default());
        let good = leaf(&clients, (2020, 2090));
        assert!(ask(&mut connect(s.addr, &ca, BOTH, Some(&good)), 1).is_ok());
        assert!(ask(&mut connect(s.addr, &ca, BOTH, None), 1).is_err());
        let other = leaf(&ca, (2020, 2090));
        assert!(ask(&mut connect(s.addr, &ca, BOTH, Some(&other)), 1).is_err());
        let old = leaf(&clients, (2020, 2021));
        assert!(ask(&mut connect(s.addr, &ca, BOTH, Some(&old)), 1).is_err());
    }

    /// Connections that never finish their handshake keep nobody else out, hold their slots, and are closed.
    #[test]
    fn stalled_handshakes() {
        let (ca, d) = (ca(), Dir::new("stalled"));
        let limits = Limits {
            max_connections: 4,
            header_timeout: Duration::from_millis(600),
            ..Limits::default()
        };
        let s = serve(Arc::new(Tls::load(d.pair(&leaf(&ca, (2020, 2090)))).unwrap().0), limits);
        // silent, and one that trickles a record
        let mut idle: Vec<TcpStream> = (0..3).map(|_| TcpStream::connect(s.addr).unwrap()).collect();
        idle[0].write_all(&[0x16, 3, 1, 0x10, 0]).unwrap();
        let t = Instant::now();
        assert!(ask(&mut connect(s.addr, &ca, BOTH, None), 1).is_ok());
        assert!(t.elapsed() < Duration::from_millis(500), "{:?}", t.elapsed());
        // (the slot of the one answered is free a moment after its answer: one that comes before that is closed at once)
        let held = |mut c: TcpStream| {
            c.set_read_timeout(Some(Duration::from_millis(50))).unwrap();
            matches!(c.read(&mut [0]), Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut))
                .then_some(c)
        };
        idle.push(
            (0..50)
                .find_map(|_| held(TcpStream::connect(s.addr).unwrap()))
                .expect("a slot"),
        );
        // (all are taken: one of the spare connections says so)
        let full = ask(&mut connect(s.addr, &ca, BOTH, None), 1).unwrap();
        assert!(full.starts_with("HTTP/1.1 429"), "{full}");
        while t.elapsed() < Duration::from_secs(2) {
            let _ = idle[0].write_all(&[0]);
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(ask(&mut connect(s.addr, &ca, BOTH, None), 1).is_ok());
    }

    #[test]
    fn unusable_files() {
        let (ca, d) = (ca(), Dir::new("unusable"));
        let good = leaf(&ca, (2020, 2090));
        let fails = |c: &TlsConfig, want: &str| {
            let e = Tls::load(c.clone()).err().unwrap();
            assert!(e.contains(want) && e.contains(d.0.to_str().unwrap()), "{e}");
            assert!(!e.contains("BEGIN"), "{e}");
        };
        let mut c = d.pair(&good);
        assert!(Tls::load(c.clone()).is_ok());
        c.key = d.0.join("none.pem");
        fails(&c, "cannot read the key file");
        fails(&d.pair(&(good.0.clone(), good.0.clone())), "holds no private key");
        fails(&d.pair(&(good.1.clone(), good.1.clone())), "holds no certificate");
        fails(&d.pair(&("".into(), good.1.clone())), "holds no certificate");
        let key = good.1.replace("PRIVATE KEY", "ENCRYPTED PRIVATE KEY");
        fails(&d.pair(&(good.0.clone(), key)), "encrypted");
        fails(
            &d.pair(&(good.0.clone(), leaf(&ca, (2020, 2090)).1)),
            "does not belong to the certificate",
        );
        fails(&d.pair(&leaf(&ca, (2020, 2021))), "has expired");
        fails(&d.pair(&leaf(&ca, (2080, 2090))), "is not valid yet");
        let mut c = d.pair(&good);
        c.client_ca = Some(d.put("ca.pem", "nothing"));
        fails(&c, "client CA file");
    }

    #[test]
    fn changed_files_are_taken_and_bad_ones_are_not() {
        let (first, second, d) = (ca(), ca(), Dir::new("reload"));
        let pair = leaf(&first, (2020, 2090));
        let (tls, mut seen) = Tls::load(d.pair(&pair)).unwrap();
        let tls = Arc::new(tls);
        let s = serve(tls.clone(), Limits::default());
        let ok = |ca: &Ca| ask(&mut connect(s.addr, ca, BOTH, None), 1).is_ok();
        let new = leaf(&second, (2020, 2090));
        // half of a change: the new certificate with the old key
        d.pair(&(new.0.clone(), pair.1.clone()));
        tls.refresh(&mut seen);
        assert!(ok(&first) && !ok(&second));
        std::fs::remove_file(d.0.join("key.pem")).unwrap();
        tls.refresh(&mut seen);
        assert!(ok(&first));
        d.pair(&new);
        tls.refresh(&mut seen);
        assert!(!ok(&first) && ok(&second));
    }

    #[test]
    fn the_end_of_a_certificate_is_told_once_a_day() {
        let (ca, d) = (ca(), Dir::new("ends"));
        let (tls, _) = Tls::load(d.pair(&leaf(&ca, (2020, 2090)))).unwrap();
        let (end, mut told) = (tls.active.read().unwrap().until, 0);
        assert!(end > now());
        assert_eq!(tls.ending(&mut told, end - 15 * DAY), None);
        assert!(expires().is_some());
        let said = tls.ending(&mut told, end - 3 * DAY - 5);
        assert_eq!(said.as_deref(), Some("the TLS certificate expires in 3 days"));
        assert_eq!(tls.ending(&mut told, end - 2 * DAY - 10), None);
        assert!(tls
            .ending(&mut told, end + DAY)
            .is_some_and(|t| t.contains("has expired")));
    }

    #[test]
    fn the_certificates_in_use_are_listed() {
        let d = Dir::new("listed");
        let key = KeyPair::generate().unwrap();
        let mut p = CertificateParams::new(vec!["localhost".into()]).unwrap();
        p.not_after = rcgen::date_time_ymd(2090, 1, 1);
        p.serial_number = Some(vec![0x0a, 0xbc].into());
        let mut dn = rcgen::DistinguishedName::new();
        dn.push(rcgen::DnType::CountryName, "KG");
        dn.push(rcgen::DnType::OrganizationName, "a, b");
        dn.push(rcgen::DnType::CommonName, "node 1");
        p.distinguished_name = dn;
        let cert = p.self_signed(&key).unwrap();
        let (tls, _) = Tls::load(d.pair(&(cert.pem(), key.serialize_pem()))).unwrap();
        let of = tls.active.read().unwrap().shown.clone();
        assert_eq!(of.as_array().unwrap().len(), 1);
        let name = "CN=node 1, O=\"a, b\", C=KG";
        for (k, v) in [
            ("subject_dn", name.into()),
            ("issuer", name.into()),
            ("serial_number", "abc".into()),
            ("format", "PEM".into()),
            ("expiry", "2090-01-01T00:00:00.000Z".into()),
            ("has_private_key", serde_json::Value::Bool(true)),
        ] {
            assert_eq!(of[0][k], v, "{k} of {of}");
        }
        assert_eq!(oid(&[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d]), "1.2.840.113549");
    }

    /// A certificate that was not of the time when it came is taken when it is, though the files stay as they are.
    #[test]
    fn a_certificate_is_taken_when_its_time_comes() {
        let (first, second, d) = (ca(), ca(), Dir::new("early"));
        let (tls, mut seen) = Tls::load(d.pair(&leaf(&first, (2020, 2090)))).unwrap();
        let tls = Arc::new(tls);
        let s = serve(tls.clone(), Limits::default());
        let ok = |ca: &Ca| ask(&mut connect(s.addr, ca, BOTH, None), 1).is_ok();
        let early = |after: i64| {
            let key = KeyPair::generate().unwrap();
            let mut p = CertificateParams::new(vec!["localhost".into()]).unwrap();
            p.not_before = SystemTime::now()
                .checked_add(Duration::from_secs(after as u64))
                .unwrap()
                .into();
            p.not_after = rcgen::date_time_ymd(2090, 1, 1);
            (
                p.signed_by(&key, &second.0, &second.1).unwrap().pem(),
                key.serialize_pem(),
            )
        };
        d.pair(&early(3));
        tls.refresh(&mut seen);
        let (from, _) = seen.valid.expect("it waits for its time");
        // (looked at again before that, it is not even read)
        tls.refresh(&mut seen);
        assert!(seen.valid.is_some() && ok(&first) && !ok(&second));
        while now() < from {
            std::thread::sleep(Duration::from_millis(50));
        }
        tls.refresh(&mut seen);
        assert!(seen.valid.is_none() && !ok(&first) && ok(&second));
        // files that are bad for another reason are not tried again
        d.pair(&("nothing".into(), "nothing".into()));
        tls.refresh(&mut seen);
        assert!(seen.valid.is_none() && ok(&second));
    }

    #[test]
    fn certificate_times() {
        assert_eq!(asn1_time(0x17, b"700101000000Z"), Some(0));
        assert_eq!(asn1_time(0x17, b"261215120000Z"), Some(1_797_336_000));
        assert_eq!(asn1_time(0x18, b"20520229235959Z"), Some(2_592_863_999));
        assert_eq!(asn1_time(0x17, b"2612151200Z"), None);
        assert_eq!(asn1_time(0x18, b"20521329235959Z"), None);
        assert_eq!(der(&[0x30, 0x82, 0xff]), None);
        assert_eq!(validity(b"nonsense"), None);
    }
}
