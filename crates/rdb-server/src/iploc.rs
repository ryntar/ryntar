//! The `geoip` and `ip_location` processors: what databases in the format of MaxMind say of an address.
//!
//! The server brings no database and fetches none: whoever runs it puts `.mmdb` files into a directory
//! (`--geoip-dir`, or `ingest-geoip` in the configuration directory). A file that is changed, added or removed is
//! noticed with the next document.
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::mmdb::Reader;
use crate::util::Compiled;
use base64::Engine;
use rdb_common::sync::{Arc, LazyLock, Mutex, RwLock};
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

/// The file a definition means that names none.
pub const DEFAULT_FILE: &str = "GeoLite2-City.mmdb";

/// Everything a database may say, in the order an error lists it.
const PROPERTIES: [&str; 49] = [
    "ip",
    "country_confidence",
    "country_in_european_union",
    "country_iso_code",
    "country_name",
    "continent_code",
    "continent_name",
    "region_iso_code",
    "region_name",
    "city_confidence",
    "city_name",
    "timezone",
    "location",
    "asn",
    "organization_name",
    "network",
    "hosting_provider",
    "tor_exit_node",
    "anonymous_vpn",
    "anonymous",
    "public_proxy",
    "residential_proxy",
    "domain",
    "isp",
    "isp_organization_name",
    "mobile_country_code",
    "mobile_network_code",
    "connection_type",
    "user_type",
    "type",
    "postal_code",
    "postal_confidence",
    "accuracy_radius",
    "hosting",
    "tor",
    "proxy",
    "relay",
    "vpn",
    "service",
    "registered_country_in_european_union",
    "registered_country_iso_code",
    "registered_country_name",
    "anycast",
    "mobile",
    "satellite",
    "dma_code",
    "geoname_id",
    "asn_changed_date",
    "geo_changed_date",
];

/// How a value is read out of a record.
#[derive(Clone, Copy, PartialEq)]
enum As {
    Text,
    /// a text with more than blanks in it
    Filled,
    Whole,
    Bool,
    /// `false` when it is not there
    Yes,
    /// a number behind the letters `AS`
    System,
    /// `true` or `false` as a text, and an empty one for `false`
    BoolText,
    /// one of the names the maker of the databases knows
    Connection,
    // those that are made of more than one value
    Ip,
    Network,
    /// `false` when it is not there, and nothing without a country
    Union,
    /// the code of the country and that of the last subdivision
    Region,
    RegionName,
    /// two numbers, or texts of numbers
    Location,
    LocationText,
}

/// What a kind of database says: the property, where it is, how it is read; and which come when a definition names none.
struct Kind {
    says: &'static [(&'static str, &'static str, As)],
    default: &'static [&'static str],
}

const COUNTRY: &[&str] = &["continent_name", "country_name", "country_iso_code"];
const CITY: &[&str] = &[
    "country_iso_code",
    "country_name",
    "continent_name",
    "region_iso_code",
    "region_name",
    "city_name",
    "location",
];

static KIND_CITY: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("country_in_european_union", "country", As::Union),
        ("country_iso_code", "country.iso_code", As::Text),
        ("country_name", "country.names.en", As::Text),
        ("continent_code", "continent.code", As::Text),
        ("continent_name", "continent.names.en", As::Text),
        ("region_iso_code", "", As::Region),
        ("region_name", "", As::RegionName),
        ("city_name", "city.names.en", As::Text),
        ("timezone", "location.time_zone", As::Text),
        ("location", "location.latitude location.longitude", As::Location),
        ("accuracy_radius", "location.accuracy_radius", As::Whole),
        ("postal_code", "postal.code", As::Text),
        ("registered_country_in_european_union", "registered_country", As::Union),
        ("registered_country_iso_code", "registered_country.iso_code", As::Text),
        ("registered_country_name", "registered_country.names.en", As::Text),
    ],
    default: CITY,
};

static KIND_COUNTRY: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("country_in_european_union", "country", As::Union),
        ("country_iso_code", "country.iso_code", As::Text),
        ("country_name", "country.names.en", As::Text),
        ("continent_code", "continent.code", As::Text),
        ("continent_name", "continent.names.en", As::Text),
        ("registered_country_in_european_union", "registered_country", As::Union),
        ("registered_country_iso_code", "registered_country.iso_code", As::Text),
        ("registered_country_name", "registered_country.names.en", As::Text),
    ],
    default: COUNTRY,
};

static KIND_ASN: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("asn", "autonomous_system_number", As::Whole),
        ("organization_name", "autonomous_system_organization", As::Text),
        ("network", "", As::Network),
    ],
    default: &["ip", "asn", "organization_name", "network"],
};

static KIND_ANONYMOUS: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("hosting_provider", "is_hosting_provider", As::Yes),
        ("tor_exit_node", "is_tor_exit_node", As::Yes),
        ("anonymous_vpn", "is_anonymous_vpn", As::Yes),
        ("anonymous", "is_anonymous", As::Yes),
        ("public_proxy", "is_public_proxy", As::Yes),
        ("residential_proxy", "is_residential_proxy", As::Yes),
    ],
    default: &[
        "hosting_provider",
        "tor_exit_node",
        "anonymous_vpn",
        "anonymous",
        "public_proxy",
        "residential_proxy",
    ],
};

static KIND_CONNECTION: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("connection_type", "connection_type", As::Connection),
    ],
    default: &["connection_type"],
};

static KIND_DOMAIN: Kind = Kind {
    says: &[("ip", "", As::Ip), ("domain", "domain", As::Text)],
    default: &["domain"],
};

static KIND_ENTERPRISE: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("country_confidence", "country.confidence", As::Whole),
        ("country_in_european_union", "country", As::Union),
        ("country_iso_code", "country.iso_code", As::Text),
        ("country_name", "country.names.en", As::Text),
        ("continent_code", "continent.code", As::Text),
        ("continent_name", "continent.names.en", As::Text),
        ("region_iso_code", "", As::Region),
        ("region_name", "", As::RegionName),
        ("city_confidence", "city.confidence", As::Whole),
        ("city_name", "city.names.en", As::Text),
        ("timezone", "location.time_zone", As::Text),
        ("location", "location.latitude location.longitude", As::Location),
        ("asn", "traits.autonomous_system_number", As::Whole),
        ("organization_name", "traits.autonomous_system_organization", As::Text),
        ("network", "", As::Network),
        ("hosting_provider", "traits.is_hosting_provider", As::Yes),
        ("tor_exit_node", "traits.is_tor_exit_node", As::Yes),
        ("anonymous_vpn", "traits.is_anonymous_vpn", As::Yes),
        ("anonymous", "traits.is_anonymous", As::Yes),
        ("public_proxy", "traits.is_public_proxy", As::Yes),
        ("residential_proxy", "traits.is_residential_proxy", As::Yes),
        ("domain", "traits.domain", As::Text),
        ("isp", "traits.isp", As::Text),
        ("isp_organization_name", "traits.organization", As::Text),
        ("mobile_country_code", "traits.mobile_country_code", As::Text),
        ("mobile_network_code", "traits.mobile_network_code", As::Text),
        ("user_type", "traits.user_type", As::Text),
        ("connection_type", "traits.connection_type", As::Connection),
        ("postal_code", "postal.code", As::Text),
        ("postal_confidence", "postal.confidence", As::Whole),
        ("accuracy_radius", "location.accuracy_radius", As::Whole),
        ("registered_country_in_european_union", "registered_country", As::Union),
        ("registered_country_iso_code", "registered_country.iso_code", As::Text),
        ("registered_country_name", "registered_country.names.en", As::Text),
    ],
    default: CITY,
};

static KIND_ISP: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("asn", "autonomous_system_number", As::Whole),
        ("organization_name", "autonomous_system_organization", As::Text),
        ("network", "", As::Network),
        ("isp", "isp", As::Text),
        ("isp_organization_name", "organization", As::Text),
        ("mobile_country_code", "mobile_country_code", As::Text),
        ("mobile_network_code", "mobile_network_code", As::Text),
    ],
    default: &[
        "ip",
        "asn",
        "organization_name",
        "network",
        "isp",
        "isp_organization_name",
        "mobile_country_code",
        "mobile_network_code",
    ],
};

static KIND_INFO_ASN: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("asn", "asn", As::System),
        ("organization_name", "name", As::Text),
        ("network", "", As::Network),
        ("domain", "domain", As::Text),
        ("country_iso_code", "country", As::Text),
        ("type", "type", As::Text),
    ],
    default: &["ip", "asn", "organization_name", "network"],
};

static KIND_INFO_CITY: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("country_iso_code", "country", As::Text),
        ("region_name", "region", As::Text),
        ("city_name", "city", As::Text),
        ("timezone", "timezone", As::Text),
        ("location", "lat lng", As::LocationText),
        ("postal_code", "postal_code", As::Text),
    ],
    default: &["country_iso_code", "region_name", "city_name", "location"],
};

static KIND_INFO_COUNTRY: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("continent_code", "continent", As::Text),
        ("continent_name", "continent_name", As::Text),
        ("country_name", "country_name", As::Text),
        ("country_iso_code", "country", As::Text),
    ],
    default: COUNTRY,
};

static KIND_INFO_PRIVACY: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("hosting", "hosting", As::BoolText),
        ("proxy", "proxy", As::BoolText),
        ("relay", "relay", As::BoolText),
        ("tor", "tor", As::BoolText),
        ("vpn", "vpn", As::BoolText),
        ("service", "service", As::Filled),
    ],
    default: &["hosting", "proxy", "relay", "tor", "vpn", "service"],
};

static KIND_INFO_PLUS: Kind = Kind {
    says: &[
        ("ip", "", As::Ip),
        ("city_name", "city", As::Filled),
        ("region_name", "region", As::Filled),
        ("region_iso_code", "region_code", As::Filled),
        ("country_name", "country", As::Filled),
        ("country_iso_code", "country_code", As::Filled),
        ("continent_name", "continent", As::Filled),
        ("continent_code", "continent_code", As::Filled),
        ("location", "latitude longitude", As::Location),
        ("timezone", "timezone", As::Filled),
        ("postal_code", "postal_code", As::Filled),
        ("dma_code", "dma_code", As::Filled),
        ("geoname_id", "geoname_id", As::Filled),
        ("accuracy_radius", "radius", As::Whole),
        ("asn", "asn", As::System),
        ("organization_name", "as_name", As::Filled),
        ("domain", "as_domain", As::Filled),
        ("type", "as_type", As::Filled),
        ("isp", "carrier_name", As::Filled),
        ("mobile_country_code", "mcc", As::Filled),
        ("mobile_network_code", "mnc", As::Filled),
        ("asn_changed_date", "as_changed", As::Filled),
        ("geo_changed_date", "geo_changed", As::Filled),
        ("anonymous", "is_anonymous", As::Bool),
        ("anycast", "is_anycast", As::Bool),
        ("hosting", "is_hosting", As::Bool),
        ("mobile", "is_mobile", As::Bool),
        ("satellite", "is_satellite", As::Bool),
        ("proxy", "is_proxy", As::Bool),
        ("relay", "is_relay", As::Bool),
        ("tor", "is_tor", As::Bool),
        ("vpn", "is_vpn", As::Bool),
        ("service", "privacy_name", As::Filled),
        ("network", "", As::Network),
    ],
    default: CITY,
};

/// The kind of a database by the type it names; `None`: not one of those that are read.
fn kind_of(typ: &str) -> Option<&'static Kind> {
    let low = typ.to_lowercase();
    if low.starts_with("ipinfo") {
        const NO_MATTER: [&str; 8] = [
            "ipinfo", "extended", "free", "generic", "ip", "sample", "standard", "mmdb",
        ];
        let parts = low.split([' ', '_', '.']).filter(|p| !NO_MATTER.contains(p));
        let name = parts.collect::<Vec<_>>().join("_");
        if low.contains("extended") || name.contains("country_asn") {
            return None;
        }
        return [
            ("plus", &KIND_INFO_PLUS),
            ("asn", &KIND_INFO_ASN),
            ("country", &KIND_INFO_COUNTRY),
            ("location", &KIND_INFO_CITY),
            ("privacy", &KIND_INFO_PRIVACY),
        ]
        .into_iter()
        .find_map(|(part, k)| name.contains(part).then_some(k));
    }
    [
        ("-City", &KIND_CITY),
        ("-Country", &KIND_COUNTRY),
        ("-ASN", &KIND_ASN),
        ("-Anonymous-IP", &KIND_ANONYMOUS),
        ("-Connection-Type", &KIND_CONNECTION),
        ("-Domain", &KIND_DOMAIN),
        ("-Enterprise", &KIND_ENTERPRISE),
        ("-ISP", &KIND_ISP),
    ]
    .into_iter()
    .find_map(|(end, k)| typ.ends_with(end).then_some(k))
}

// ---------------------------------------------------------------------------------------------------------
// records

/// The value at a path of keys.
fn at<'a>(record: &'a J, path: &str) -> Option<&'a J> {
    path.split('.').try_fold(record, |v, k| v.get(k))
}

fn text<'a>(record: &'a J, path: &str) -> Option<&'a str> {
    at(record, path)?.as_str()
}

/// The address and the length of a network the way Java prints them: all eight groups of an IPv6 address.
fn network(address: &[u8], bits: u32) -> String {
    let mut a = address.to_vec();
    for (i, b) in a.iter_mut().enumerate() {
        let kept = bits.saturating_sub(i as u32 * 8).min(8);
        *b &= !(0xffu32 >> kept) as u8;
    }
    let shown: Vec<String> = match a.len() {
        4 => a.iter().map(u8::to_string).collect(),
        _ => a
            .chunks(2)
            .map(|c| format!("{:x}", u16::from_be_bytes([c[0], c[1]])))
            .collect(),
    };
    format!("{}/{bits}", shown.join(if a.len() == 4 { "." } else { ":" }))
}

/// Everything a record says of the address, as the properties name it.
fn said(kind: &Kind, record: &J, address: &[u8], bits: u32, ip: &str) -> Map<String, J> {
    let mut out = Map::new();
    // (the last subdivision is the smallest)
    let region = at(record, "subdivisions").and_then(|s| s.as_array()?.last());
    let blank = |s: &str| s.trim().is_empty();
    for (name, path, how) in kind.says {
        let two = || {
            let (a, b) = path.split_once(' ')?;
            at(record, a).zip(at(record, b))
        };
        let place = |p: Option<(f64, f64)>| p.map(|(lat, lon)| json!({"lat": lat, "lon": lon}));
        let v = match how {
            As::Text => text(record, path).map(J::from),
            As::Filled => text(record, path).filter(|s| !blank(s)).map(J::from),
            As::Whole => at(record, path).filter(|v| v.is_u64() || v.is_i64()).cloned(),
            As::Bool => at(record, path).filter(|v| v.is_boolean()).cloned(),
            As::Yes => Some(J::Bool(at(record, path) == Some(&J::Bool(true)))),
            As::System => text(record, path).and_then(|s| {
                let digits = s.to_uppercase().replace("AS", "");
                digits.trim().parse::<i64>().ok().map(J::from)
            }),
            As::BoolText => text(record, path).and_then(|s| match s.to_lowercase().trim() {
                "true" => Some(J::Bool(true)),
                "false" | "" => Some(J::Bool(false)),
                _ => None,
            }),
            As::Connection => {
                const NAMES: [&str; 5] = ["Dialup", "Cable/DSL", "Corporate", "Cellular", "Satellite"];
                text(record, path).filter(|s| NAMES.contains(s)).map(J::from)
            }
            As::Ip => Some(J::from(ip)),
            As::Network => Some(J::from(network(address, bits))),
            As::Union => at(record, path).filter(|c| text(c, "iso_code").is_some()).map(|c| {
                let member = at(c, "is_in_european_union") == Some(&J::Bool(true));
                J::Bool(member)
            }),
            As::Region => {
                let codes = text(record, "country.iso_code").zip(region.and_then(|r| text(r, "iso_code")));
                codes.map(|(c, r)| J::String(format!("{c}-{r}")))
            }
            As::RegionName => region.and_then(|r| text(r, "names.en")).map(J::from),
            As::Location => place(two().and_then(|(a, b)| Some((a.as_f64()?, b.as_f64()?)))),
            As::LocationText => {
                let number = |v: &J| v.as_str()?.trim().parse::<f64>().ok();
                place(two().and_then(|(a, b)| Some((number(a)?, number(b)?))))
            }
        };
        if let Some(v) = v {
            out.insert((*name).into(), v);
        }
    }
    out
}

// ---------------------------------------------------------------------------------------------------------
// the files

/// What tells a file from the one that had its name before.
#[derive(Clone, PartialEq)]
struct Mark {
    changed: Option<std::time::SystemTime>,
    len: u64,
    inode: u64,
}

pub struct Database {
    file: String,
    /// a number of its own for the cache
    n: u64,
    reader: Reader,
    kind: Option<&'static Kind>,
}

static DIRECTORY: RwLock<Option<PathBuf>> = RwLock::new(None);

/// The files that were read, by name; also those that are no databases, and why.
type Open = HashMap<String, (Mark, Result<Arc<Database>, String>)>;
static OPEN: LazyLock<RwLock<Open>> = LazyLock::new(Default::default);

/// Sets the directory of the databases at the start of a server; none: the one in the configuration directory.
pub fn configure(dir: Option<&Path>) -> EsResult<()> {
    if let Some(d) = dir.filter(|d| !d.is_dir()) {
        let why = format!("the directory of databases [{}] is not a directory", d.display());
        return Err(EsError::illegal(why));
    }
    *DIRECTORY.write().unwrap_or_else(|e| e.into_inner()) = dir.map(PathBuf::from);
    Ok(())
}

fn directory() -> Option<PathBuf> {
    let own = DIRECTORY.read().unwrap_or_else(|e| e.into_inner()).clone();
    own.or_else(|| crate::analysis_files::below("ingest-geoip"))
}

fn mark(path: &Path) -> Option<Mark> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(path).ok().filter(|m| m.is_file())?;
    Some(Mark {
        changed: m.modified().ok(),
        len: m.len(),
        inode: m.ino(),
    })
}

/// The database in a file of the directory; `None` when there is no such file.
fn open(file: &str) -> Option<Result<Arc<Database>, String>> {
    // (a name, not a path)
    if !file.ends_with(".mmdb") || file.contains(['/', '\0']) {
        return None;
    }
    let path = directory()?.join(file);
    let Some(now) = mark(&path) else {
        if OPEN.read().is_ok_and(|o| o.contains_key(file)) {
            OPEN.write().unwrap_or_else(|e| e.into_inner()).remove(file);
        }
        return None;
    };
    if let Some((m, d)) = OPEN.read().unwrap_or_else(|e| e.into_inner()).get(file) {
        if *m == now {
            return Some(d.clone());
        }
    }
    static N: AtomicU64 = AtomicU64::new(0);
    let read = || -> Result<Arc<Database>, String> {
        let f = std::fs::File::open(&path).map_err(|e| e.to_string())?;
        let reader = Reader::open(f)?;
        Ok(Arc::new(Database {
            file: file.to_string(),
            n: N.fetch_add(1, Relaxed),
            kind: kind_of(&reader.kind),
            reader,
        }))
    };
    let found = read();
    // (what is wrong with the disk or the rights may pass, and the file looks the same then)
    if std::fs::File::open(&path).is_err() {
        return Some(found);
    }
    let mut all = OPEN.write().unwrap_or_else(|e| e.into_inner());
    all.insert(file.to_string(), (now, found.clone()));
    Some(found)
}

/// The names of the databases in the directory.
fn files() -> Vec<String> {
    let entries = directory().and_then(|d| std::fs::read_dir(d).ok());
    let names = entries.into_iter().flatten().flatten().filter_map(|e| {
        let name = e.file_name().into_string().ok().filter(|n| n.ends_with(".mmdb"))?;
        mark(&e.path()).map(|_| name)
    });
    let mut names: Vec<String> = names.collect();
    names.sort();
    names
}

// ---------------------------------------------------------------------------------------------------------
// the processors

/// What was found for the last addresses, up to this many bytes. An empty map: nothing is known of the address.
const KEPT: usize = 8 << 20;
type Said = Arc<Map<String, J>>;
static SAID: LazyLock<Mutex<Compiled<Said, KEPT>>> = LazyLock::new(Default::default);

static HITS: AtomicU64 = AtomicU64::new(0);
static MISSES: AtomicU64 = AtomicU64::new(0);
static HIT_NANOS: AtomicU64 = AtomicU64::new(0);
static MISS_NANOS: AtomicU64 = AtomicU64::new(0);

/// As [`crate::ingest::shrink_regexes`].
pub fn shrink(bytes: usize) -> usize {
    let mut free = SAID.try_lock().map_or(0, |mut c| c.shrink(bytes));
    if free < bytes {
        if let Ok(open) = OPEN.try_read() {
            free += open
                .values()
                .filter_map(|d| Some(d.1.as_ref().ok()?.reader.shrink()))
                .sum::<usize>();
        }
    }
    free
}

/// A definition whose database is there.
pub struct Lookup {
    database: Arc<Database>,
    kind: &'static Kind,
    /// the names of the properties to give
    on: Vec<&'static str>,
}

fn wrong(property: &'static str, why: String) -> EsError {
    let mut e = EsError::new(400, "parse_exception", format!("[{property}] {why}"));
    e.extra.push(("property_name".into(), property.into()));
    e
}

/// The database and the properties of a definition of the type `processor`; `None` when the file is not there.
pub fn lookup(processor: &str, cfg: &J) -> EsResult<Option<Lookup>> {
    let file = cfg.get("database_file").and_then(J::as_str).unwrap_or(DEFAULT_FILE);
    let Some(found) = open(file) else { return Ok(None) };
    let database = found.map_err(|e| wrong("database_file", format!("the file [{file}] cannot be read: {e}")))?;
    let typ = &database.reader.kind;
    let unsupported = || {
        wrong(
            "database_file",
            format!("Unsupported database type [{typ}] for file [{file}]"),
        )
    };
    let kind = database.kind.ok_or_else(unsupported)?;
    let mut on: Vec<&'static str> = Vec::new();
    let named = cfg.get("properties").and_then(J::as_array);
    for p in named.into_iter().flatten().filter_map(J::as_str) {
        let low = p.to_lowercase();
        let Some((name, ..)) = kind.says.iter().find(|s| s.0 == low) else {
            let valid = PROPERTIES.iter().filter(|n| kind.says.iter().any(|s| s.0 == **n));
            let valid: Vec<String> = valid.map(|n| n.to_uppercase()).collect();
            let why = format!("illegal property value [{p}]. valid values are [{}]", valid.join(", "));
            return Err(wrong("properties", why));
        };
        on.push(name);
    }
    // (an empty list is nothing at all)
    if named.is_none() {
        on.extend(kind.default);
    }
    // (the older processor is for the databases of MaxMind alone)
    if processor == "geoip" && typ.to_lowercase().starts_with("ipinfo") {
        return Err(unsupported());
    }
    Ok(Some(Lookup { database, kind, on }))
}

impl Lookup {
    /// What is known of an address; an empty map for nothing.
    pub fn of(&self, ip: &str) -> EsResult<Map<String, J>> {
        let started = Instant::now();
        let address = crate::ip::parse(ip).ok_or_else(|| EsError::illegal(crate::ip::not_literal(ip)))?;
        let shown = crate::ip::format(&address);
        let key = format!("{} {shown}", self.database.n);
        let kept = SAID.lock().ok().and_then(|c| c.get(&key));
        let spent = |n: &AtomicU64, nanos: &AtomicU64| {
            n.fetch_add(1, Relaxed);
            nanos.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        };
        let all = match kept {
            Some(all) => {
                spent(&HITS, &HIT_NANOS);
                all
            }
            None => {
                let v4 = crate::ip::v4_of(&address);
                let bytes = v4.as_ref().map_or(&address[..], |a| &a[..]);
                let found = self.database.reader.find(bytes).map_err(EsError::illegal)?;
                let all = found.map_or_else(Map::new, |(record, bits)| said(self.kind, &record, bytes, bits, &shown));
                let all = Arc::new(all);
                let held = 256 + crate::util::json_heap(&J::Object((*all).clone()));
                if held < KEPT / 64 {
                    if let Ok(mut c) = SAID.lock() {
                        c.insert(key, all.clone(), held);
                    }
                }
                spent(&MISSES, &MISS_NANOS);
                all
            }
        };
        let some = self
            .on
            .iter()
            .filter_map(|p| Some((p.to_string(), all.get(*p)?.clone())));
        Ok(some.collect())
    }
}

// ---------------------------------------------------------------------------------------------------------
// what there is to see of it

/// `GET _ingest/geoip/stats`: of a server whose downloader is off, and of this node.
pub fn stats() -> J {
    let count = SAID.lock().map_or(0, |c| c.len()) as u64;
    let misses = MISSES.load(Relaxed);
    json!({
        "stats": {
            "successful_downloads": 0,
            "failed_downloads": 0,
            "total_download_time": 0,
            "databases_count": 0,
            "skipped_updates": 0,
            "expired_databases": 0,
        },
        "nodes": {
            crate::obs::node_id(): {
                "config_databases": files(),
                "cache_stats": {
                    "count": count,
                    "hits": HITS.load(Relaxed),
                    "misses": misses,
                    "evictions": misses.saturating_sub(count),
                    "hits_time_in_millis": HIT_NANOS.load(Relaxed) / 1_000_000,
                    "misses_time_in_millis": MISS_NANOS.load(Relaxed) / 1_000_000,
                },
            },
        },
    })
}

/// `_ingest/geoip/…` and `_ingest/ip_location/…`.
pub fn route(req: &Request, kind: &str, rest: &[&str]) -> EsResult<Response> {
    let answer = match (req.method.as_str(), kind, rest) {
        ("GET", "geoip", ["stats"]) => Ok(stats()),
        ("GET", _, ["database"]) => Ok(databases()),
        ("GET", _, ["database", ids]) => {
            let ids: Vec<&str> = ids.split(',').collect();
            match ids[..] {
                ["*"] => Ok(databases()),
                [_] => Ok(json!({"databases": []})),
                _ if ids.iter().any(|i| i.contains('*')) => Err(EsError::illegal(
                    "wildcard only supports a single value, please use comma-separated values or a single wildcard value",
                )),
                // (those that were made to be downloaded, of which there are none)
                _ => Ok(json!({"databases": []})),
            }
        }
        ("PUT", _, ["database", _]) => Err(EsError::illegal(
            "this server downloads no databases: put the .mmdb file into its directory of databases",
        )),
        ("DELETE", _, ["database", id]) => {
            let why = format!("Database configuration not found: {id}");
            Err(EsError::new(404, "resource_not_found_exception", why))
        }
        _ => Err(EsError::illegal(format!(
            "request [{}] contains unrecognized parameter or endpoint: not supported by this server",
            req.path
        ))),
    };
    answer.map(|v| Response::json(200, crate::util_fmt::to_vec(&v)))
}

/// The files of the directory that are databases.
fn databases() -> J {
    let list = files().into_iter().filter_map(|file| {
        let d = open(&file)?.ok()?;
        let id = base64::engine::general_purpose::URL_SAFE.encode(&d.file);
        Some(json!({
            "id": format!("_local_{id}"),
            "version": -1,
            "modified_date_millis": d.reader.built.saturating_mul(1000),
            "database": {
                "name": d.file.trim_end_matches(".mmdb"),
                "local": {"type": d.reader.kind},
            },
        }))
    });
    json!({"databases": list.collect::<Vec<_>>()})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mmdb::make;

    /// Its own directory for each test would need its own server: the files have names of their own instead.
    fn put(file: &str, bytes: &[u8]) {
        static ONCE: LazyLock<PathBuf> = LazyLock::new(|| {
            let dir = std::env::temp_dir().join(format!("ryntar-geoip-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            configure(Some(&dir)).unwrap();
            dir
        });
        // (as whoever replaces a file under a running server should)
        let new = ONCE.join(format!("{file}.new"));
        std::fs::write(&new, bytes).unwrap();
        std::fs::rename(new, ONCE.join(file)).unwrap();
    }

    fn city() -> J {
        json!({
            "city": {"names": {"de": "Mailand", "en": "Milan"}},
            "continent": {"code": "EU", "names": {"en": "Europe"}},
            "country": {"iso_code": "IT", "is_in_european_union": true, "names": {"en": "Italy"}},
            "location": {"latitude": 45.5, "longitude": 9.25, "accuracy_radius": 20, "time_zone": "Europe/Rome"},
            "subdivisions": [{"iso_code": "25", "names": {"en": "Lombardy"}}, {"iso_code": "MI", "names": {"en": "Milano"}}],
        })
    }

    fn of(processor: &str, cfg: J, ip: &str) -> Result<J, String> {
        let l = lookup(processor, &cfg).map_err(|e| e.reason)?.ok_or("no database")?;
        l.of(ip).map(J::Object).map_err(|e| e.reason)
    }

    #[test]
    fn a_city() {
        put(
            "c1.mmdb",
            &make::database("GeoLite2-City", true, 28, &[("9.0.0.0", 104, city())]),
        );
        let found = of("geoip", json!({"database_file": "c1.mmdb"}), "9.1.2.3").unwrap();
        let expected = json!({
            "country_iso_code": "IT", "country_name": "Italy", "continent_name": "Europe", "region_iso_code": "IT-MI",
            "region_name": "Milano", "city_name": "Milan", "location": {"lat": 45.5, "lon": 9.25},
        });
        assert_eq!(found, expected);
        let some = json!({"database_file": "c1.mmdb", "properties": ["IP", "country_in_european_union",
            "registered_country_in_european_union", "accuracy_radius", "postal_code"]});
        let expected = json!({"ip": "9.1.2.3", "country_in_european_union": true, "accuracy_radius": 20});
        assert_eq!(of("ip_location", some, "::ffff:9.1.2.3").unwrap(), expected);
        assert_eq!(
            of(
                "geoip",
                json!({"database_file": "c1.mmdb", "properties": []}),
                "9.1.2.3"
            ),
            Ok(json!({}))
        );
        assert_eq!(
            of("geoip", json!({"database_file": "c1.mmdb"}), "10.1.2.3"),
            Ok(json!({}))
        );
        let e = of("geoip", json!({"database_file": "c1.mmdb"}), "9.1.2").unwrap_err();
        assert_eq!(e, "'9.1.2' is not an IP string literal.");
        let e = of(
            "geoip",
            json!({"database_file": "c1.mmdb", "properties": ["asn"]}),
            "9.1.2.3",
        )
        .unwrap_err();
        assert!(
            e.starts_with("[properties] illegal property value [asn]. valid values are [IP, COUNTRY_IN_EU"),
            "{e}"
        );
    }

    #[test]
    fn databases_of_ipinfo() {
        let record = json!({"asn": "AS13335", "name": "One", "country": "US"});
        put(
            "i1.mmdb",
            &make::database("ipinfo standard_asn.mmdb", true, 24, &[("2001:db8::", 33, record)]),
        );
        let found = of("ip_location", json!({"database_file": "i1.mmdb"}), "2001:db8::1").unwrap();
        let expected = json!({"ip": "2001:db8::1", "asn": 13335, "organization_name": "One", "network": "2001:db8:0:0:0:0:0:0/33"});
        assert_eq!(found, expected);
        let e = of("geoip", json!({"database_file": "i1.mmdb"}), "::1").unwrap_err();
        assert_eq!(
            e,
            "[database_file] Unsupported database type [ipinfo standard_asn.mmdb] for file [i1.mmdb]"
        );
        let private = json!({"hosting": "true", "tor": "", "vpn": "maybe", "service": " "});
        put(
            "i2.mmdb",
            &make::database("ipinfo privacy", true, 24, &[("9.0.0.0", 104, private)]),
        );
        let found = of("ip_location", json!({"database_file": "i2.mmdb"}), "9.0.0.1");
        assert_eq!(found, Ok(json!({"hosting": true, "tor": false})));
    }

    #[test]
    fn a_file_that_changes_is_noticed() {
        let cfg = json!({"database_file": "f1.mmdb", "properties": ["domain"]});
        assert_eq!(of("geoip", cfg.clone(), "9.0.0.1"), Err("no database".into()));
        for name in ["a.example", "b.example"] {
            let nets = [("9.0.0.0", 104, json!({"domain": name}))];
            put("f1.mmdb", &make::database("GeoIP2-Domain", true, 24, &nets));
            assert_eq!(of("geoip", cfg.clone(), "9.0.0.1"), Ok(json!({"domain": name})));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // (a file that cannot be read for a while is the same file afterwards)
            put(
                "f2.mmdb",
                &make::database("GeoIP2-Domain", true, 24, &[("9.0.0.0", 104, json!({"domain": "c"}))]),
            );
            let path = directory().unwrap().join("f2.mmdb");
            let rights = |n| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(n)).unwrap();
            let cfg = json!({"database_file": "f2.mmdb", "properties": ["domain"]});
            rights(0o000);
            // (nobody is refused to root)
            if std::fs::File::open(&path).is_err() {
                assert!(of("geoip", cfg.clone(), "9.0.0.1").is_err());
            }
            rights(0o644);
            assert_eq!(of("geoip", cfg, "9.0.0.1"), Ok(json!({"domain": "c"})));
        }
        put("f1.mmdb", b"nothing");
        assert!(of("geoip", cfg.clone(), "9.0.0.1")
            .unwrap_err()
            .contains("cannot be read"));
        std::fs::remove_file(directory().unwrap().join("f1.mmdb")).unwrap();
        assert_eq!(of("geoip", cfg, "9.0.0.1"), Err("no database".into()));
        for name in ["../f1.mmdb", "/etc/passwd", "a/b.mmdb", "", "passwd"] {
            assert!(open(name).is_none());
        }
    }
}
