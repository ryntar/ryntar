//! The `ip` field type: IPv4 and IPv6 addresses.
//!
//! An address is kept in a keyword column as its key: the 16 bytes of the IPv6 form (an IPv4 address is the
//! IPv4-mapped `::ffff:a.b.c.d`) written as 32 lower-case hex digits. Byte order of the keys is the numeric
//! order of the addresses, so the keyword machinery (dictionary, ranges, sorting, terms) works on them as is;
//! addresses are parsed where values come in and printed where they go out.
use crate::error::{EsError, EsResult};
use crate::mapping::FieldDef;
use serde_json::Value as J;

/// An address in the 16-byte IPv6 form.
pub type Addr = [u8; 16];

/// The first address, `::`.
pub const MIN: Addr = [0; 16];

/// Length of a key: two hex digits per byte.
pub const KEY_LEN: usize = 32;

const V4_PREFIX: [u8; 12] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff];

fn v4_mapped(q: [u8; 4]) -> Addr {
    let mut a = [0u8; 16];
    a[..12].copy_from_slice(&V4_PREFIX);
    a[12..].copy_from_slice(&q);
    a
}

/// The four bytes of an IPv4 (IPv4-mapped) address.
pub fn v4_of(a: &Addr) -> Option<[u8; 4]> {
    (a[..12] == V4_PREFIX).then(|| [a[12], a[13], a[14], a[15]])
}

fn parse_octet(p: &[u8]) -> Option<u8> {
    if p.is_empty() || p.len() > 3 || (p.len() > 1 && p[0] == b'0') || !p.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n = p.iter().fold(0u32, |n, c| n * 10 + (c - b'0') as u32);
    u8::try_from(n).ok()
}

fn parse_quad(s: &[u8]) -> Option<[u8; 4]> {
    let mut out = [0u8; 4];
    let mut parts = s.split(|c| *c == b'.');
    for o in out.iter_mut() {
        *o = parse_octet(parts.next()?)?;
    }
    parts.next().is_none().then_some(out)
}

/// A group of an IPv6 literal: hex digits whose value fits 16 bits (leading zeros beyond four digits are
/// accepted, as Elasticsearch accepts them).
fn parse_hextet(p: &[u8]) -> Option<u16> {
    if p.is_empty() {
        return None;
    }
    let mut n: u32 = 0;
    for c in p {
        n = n * 16 + (*c as char).to_digit(16)?;
        if n > 0xffff {
            return None;
        }
    }
    Some(n as u16)
}

/// An IP string literal as Elasticsearch reads it: dotted IPv4 without leading zeros, or IPv6 with an optional
/// `::`, an optional trailing dotted quad and an optional zone (`%eth0`, dropped). `None` — not an address.
pub fn parse(s: &str) -> Option<Addr> {
    let mut b = s.as_bytes();
    let (mut colon, mut dot) = (false, false);
    for (i, c) in b.iter().enumerate() {
        match c {
            b'.' => dot = true,
            // a colon never follows a dot
            b':' if dot => return None,
            b':' => colon = true,
            b'%' => {
                // a zone must name something
                if i + 1 == b.len() {
                    return None;
                }
                b = &b[..i];
                break;
            }
            c if c.is_ascii_hexdigit() => {}
            _ => return None,
        }
    }
    if !colon {
        return if dot { parse_quad(b).map(v4_mapped) } else { None };
    }
    // the groups, with a trailing dotted quad standing for the last two
    if b.iter().filter(|c| **c == b':').count() > 9 {
        return None;
    }
    let mut groups: Vec<&[u8]> = b.split(|c| *c == b':').collect();
    let mut tail: Option<[u8; 4]> = None;
    if dot {
        tail = Some(parse_quad(groups.pop()?)?);
    }
    let n = groups.len() + if tail.is_some() { 2 } else { 0 };
    if !(3..=9).contains(&n) {
        return None;
    }
    // `::` is an empty group that is neither the first nor the last one (the quad counts as two groups)
    let last = n - 1;
    let mut skip = None;
    for (i, g) in groups.iter().enumerate() {
        if g.is_empty() && i > 0 && i < last {
            if skip.is_some() {
                return None;
            }
            skip = Some(i);
        }
    }
    let (mut hi, mut lo) = match skip {
        Some(i) => (i, n - i - 1),
        None => (n, 0),
    };
    if skip.is_some() {
        // a leading or trailing colon is only allowed as part of `::`
        if groups[0].is_empty() {
            hi -= 1;
            if hi != 0 {
                return None;
            }
        }
        if tail.is_none() && groups[groups.len() - 1].is_empty() {
            lo -= 1;
            if lo != 0 {
                return None;
            }
        }
    }
    let skipped = 8usize.checked_sub(hi + lo)?;
    if (skip.is_some() && skipped < 1) || (skip.is_none() && skipped != 0) {
        return None;
    }
    let mut a = [0u8; 16];
    // without `::` every group is a leading one (`hi` counts the two the quad stands for)
    for (i, g) in groups.iter().take(hi).enumerate() {
        a[2 * i..2 * i + 2].copy_from_slice(&parse_hextet(g)?.to_be_bytes());
    }
    // the groups after `::`, the quad being the last two of them
    let lo_groups = lo.saturating_sub(if tail.is_some() { 2 } else { 0 });
    for (j, g) in groups[groups.len() - lo_groups..].iter().enumerate() {
        let at = 2 * (8 - lo + j);
        a[at..at + 2].copy_from_slice(&parse_hextet(g)?.to_be_bytes());
    }
    if let Some(q) = tail {
        a[12..].copy_from_slice(&q);
    }
    Some(a)
}

/// The address as Elasticsearch prints it: dotted for IPv4, otherwise lower-case groups with the longest run
/// of two or more zero groups (the first one of equal runs) compressed to `::`.
pub fn format(a: &Addr) -> String {
    if let Some(q) = v4_of(a) {
        return format!("{}.{}.{}.{}", q[0], q[1], q[2], q[3]);
    }
    let g: Vec<u16> = (0..8).map(|i| u16::from_be_bytes([a[2 * i], a[2 * i + 1]])).collect();
    let (mut best, mut best_len, mut i) = (0, 0, 0);
    while i < 8 {
        let start = i;
        while i < 8 && g[i] == 0 {
            i += 1;
        }
        if i - start > best_len {
            (best, best_len) = (start, i - start);
        }
        i += 1;
    }
    let mut out = String::with_capacity(39);
    let mut after_number = false;
    for (i, x) in g.iter().enumerate() {
        if best_len >= 2 && (best..best + best_len).contains(&i) {
            if i == 0 || after_number {
                out.push_str("::");
            }
            after_number = false;
        } else {
            if after_number {
                out.push(':');
            }
            out.push_str(&format!("{x:x}"));
            after_number = true;
        }
    }
    out
}

/// An address as `InetAddress.getByName` of Java reads it: one to four numbers, of which the last is all that is left
/// (`10` is `0.0.0.10`), or what [`parse`] reads.
pub fn of_host(s: &str) -> Option<Addr> {
    let parts: Vec<&str> = s.split('.').collect();
    let number = |p: &&str| p.bytes().all(|b| b.is_ascii_digit()).then(|| p.parse::<u32>().ok())?;
    let Some(numbers) = parts.iter().map(number).collect::<Option<Vec<u32>>>() else {
        return parse(s);
    };
    let (last, first) = numbers.split_last()?;
    if first.len() > 3 || first.iter().any(|n| *n > 255) || u64::from(*last) >> (8 * (4 - first.len())) > 0 {
        return None;
    }
    let high = first.iter().zip([24, 16, 8]).map(|(n, by)| n << by).sum::<u32>();
    Some(v4_mapped((high | last).to_be_bytes()))
}

/// Whether an address (a text [`format`] made) is one of those whose long form begins with `prefix`: every group may have
/// all its zeros, `::` is a run of groups that are zero, and the last two may be written as an IPv4 address.
pub fn begins(text: &str, prefix: &str) -> bool {
    let (Some(addr), true) = (parse(text), prefix.contains(':') || text.contains(':')) else {
        return false;
    };
    let groups: [u16; 8] = std::array::from_fn(|i| u16::from_be_bytes([addr[2 * i], addr[2 * i + 1]]));
    if prefix
        .bytes()
        .any(|b| !matches!(b, b'0'..=b'9' | b'a'..=b'f' | b':' | b'.'))
    {
        return false;
    }
    let parts: Vec<&str> = prefix.split(':').collect();
    // the places that what was read may end at
    let mut at = 1u16;
    for (i, part) in parts.iter().enumerate() {
        let last = i + 1 == parts.len();
        let fits = |g: usize| match (part.is_empty(), last) {
            (true, true) => true,
            (true, false) => g < 8 && groups[g] == 0,
            (false, true) if part.contains('.') => {
                g == 6 && addr[..10].iter().all(|b| *b == 0) && {
                    let quad = [addr[12], addr[13], addr[14], addr[15]];
                    std::net::Ipv4Addr::from(quad).to_string().starts_with(part)
                }
            }
            (false, _) if g >= 8 => false,
            (false, true) => {
                format!("{:x}", groups[g]).starts_with(part) || format!("{:04x}", groups[g]).starts_with(part)
            }
            (false, false) => part.len() <= 4 && u16::from_str_radix(part, 16) == Ok(groups[g]),
        };
        let mut next = 0;
        for g in (0..9).filter(|g| at & 1 << g != 0) {
            match part.is_empty() && !last {
                true => (g..8).take_while(|g| fits(*g)).for_each(|g| next |= 1 << (g + 1)),
                false if fits(g) => next |= 1 << (g + 1),
                false => {}
            }
        }
        at = next;
    }
    at != 0
}

/// The key an address is stored and compared by.
pub fn key(a: &Addr) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(KEY_LEN);
    for b in a {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 15) as usize] as char);
    }
    s
}

/// The address of a key; `None` when the string is not a key.
pub fn key_addr(k: &str) -> Option<Addr> {
    let b = k.as_bytes();
    if b.len() != KEY_LEN {
        return None;
    }
    let mut a = [0u8; 16];
    for (i, o) in a.iter_mut().enumerate() {
        let hi = (b[2 * i] as char).to_digit(16)?;
        let lo = (b[2 * i + 1] as char).to_digit(16)?;
        *o = (hi * 16 + lo) as u8;
    }
    Some(a)
}

/// A stored key as the address it stands for (anything else is returned unchanged).
pub fn key_text(k: &str) -> String {
    key_addr(k).map_or_else(|| k.to_string(), |a| format(&a))
}

/// The text of a request value, as Elasticsearch turns it into a string before reading an address.
pub fn value_text(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Number(n) if n.is_f64() => crate::util_fmt::java_double_string(n.as_f64().unwrap_or(0.0)),
        other => other.to_string(),
    }
}

/// The reason Elasticsearch gives for a value that is not an address.
pub fn not_literal(text: &str) -> String {
    format!("'{text}' is not an IP string literal.")
}

/// A request value (query term, range bound, `missing`, ...) as an address.
pub fn value_addr(v: &J) -> Result<Addr, String> {
    let text = value_text(v);
    parse(&text).ok_or_else(|| not_literal(&text))
}

/// A block in CIDR notation as the inclusive range of its addresses. The prefix length counts the bits of
/// the family the address is written in; an IPv4-mapped IPv6 literal is refused as ambiguous.
pub fn cidr(mask: &str) -> Result<(Addr, Addr), String> {
    // trailing empty fields do not count (`1.2.3.4/` has one field)
    let fields = mask.trim_end_matches('/').split_once('/');
    let Some((address, prefix)) = fields.filter(|(_, p)| !p.contains('/')) else {
        return Err(format!("Expected [ip/prefix] but was [{mask}]"));
    };
    let a = parse(address).ok_or_else(|| not_literal(address))?;
    let v4 = v4_of(&a).is_some();
    if v4 && address.contains(':') {
        return Err(format!(
            "CIDR notation is not allowed with IPv6-mapped IPv4 address [{address}] as it introduces ambiguity as \
             to whether the prefix length should be interpreted as a v4 prefix length or a v6 prefix length"
        ));
    }
    let len: i64 = prefix.parse().map_err(|_| format!("For input string: \"{prefix}\""))?;
    let bits = if v4 { 32 } else { 128 };
    if !(0..=bits).contains(&len) {
        return Err(format!(
            "Illegal prefix length [{len}] in [{mask}]. Must be 0-32 for IPv4 ranges, 0-128 for IPv6 ranges"
        ));
    }
    // host bits: zero in the first address of the block, one in the last
    let first_bit = len as usize + if v4 { 96 } else { 0 };
    let (mut lo, mut hi) = (a, a);
    for bit in first_bit..128 {
        let m = 0x80u8 >> (bit & 7);
        lo[bit >> 3] &= !m;
        hi[bit >> 3] |= m;
    }
    Ok((lo, hi))
}

/// The next address; `None` after the last one.
pub fn next_up(a: &Addr) -> Option<Addr> {
    u128::from_be_bytes(*a).checked_add(1).map(u128::to_be_bytes)
}

/// The key of a request value, or the error a query on an `ip` field fails with.
pub fn query_key(v: &J) -> EsResult<String> {
    value_addr(v).map(|a| key(&a)).map_err(query_error)
}

/// The shard-level failure of a query whose value cannot be read.
pub fn query_error(reason: String) -> EsError {
    EsError::new(
        400,
        "query_shard_exception",
        format!("failed to create query: {reason}"),
    )
}

pub(crate) fn disabled(f: &FieldDef, option: &str) -> bool {
    f.extra.get(option) == Some(&J::Bool(false))
}

/// A field mapped with neither `index` nor `doc_values` cannot be searched.
pub fn check_searchable(f: &FieldDef) -> EsResult<()> {
    if disabled(f, "index") && disabled(f, "doc_values") {
        return Err(query_error(format!(
            "Cannot search on field [{}] since it is not indexed nor has doc values.",
            f.path
        )));
    }
    Ok(())
}

/// Sorting, aggregations and scripts read doc values: a field mapped with `doc_values: false` has none.
pub fn check_doc_values(f: &FieldDef) -> EsResult<()> {
    if disabled(f, "doc_values") {
        return Err(EsError::illegal(format!(
            "Can't load fielddata on [{}] because fielddata is unsupported on fields of type [{}]. Use doc values \
             instead.",
            f.path,
            match f.token_count {
                Some(_) => "integer",
                None => f.type_name(),
            }
        )));
    }
    Ok(())
}

/// The error of an aggregation that does not take `ip` fields.
pub fn no_such_agg(field: &str, agg: &str) -> EsError {
    EsError::illegal(format!(
        "Field [{field}] of type [ip] is not supported for aggregation [{agg}]"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Option<String> {
        parse(s).map(|a| format(&a))
    }

    #[test]
    fn parses_and_prints_like_elasticsearch() {
        for (given, printed) in [
            ("1.2.3.4", "1.2.3.4"),
            ("::FFFF:1.2.3.5", "1.2.3.5"),
            ("::ffff:102:304", "1.2.3.4"),
            ("0:0:0:0:0:ffff:0:0", "0.0.0.0"),
            ("2001:DB8::1", "2001:db8::1"),
            ("fe80::1%eth0", "fe80::1"),
            ("1.2.3.4%eth0", "1.2.3.4"),
            ("::1.2.3.4%eth0", "::102:304"),
            ("::", "::"),
            ("::1.2.3.4", "::102:304"),
            ("0:0:0:0:0:0:1.2.3.9", "::102:309"),
            ("2001:0db8:0000:0000:0001:0000:0000:0001", "2001:db8::1:0:0:1"),
            ("::ffff:0:1.2.3.4", "::ffff:0:102:304"),
            ("1:2:3:4:5:6:7::", "1:2:3:4:5:6:7:0"),
            ("::2:3:4:5:6:7:8", "0:2:3:4:5:6:7:8"),
            ("1:2:3:4:5:6:1.2.3.4", "1:2:3:4:5:6:102:304"),
            ("1:0:0:2:0:0:0:3", "1:0:0:2::3"),
            ("1:0:0:2:3:0:0:4", "1::2:3:0:0:4"),
            ("1:0:2:3:4:5:6:7", "1:0:2:3:4:5:6:7"),
            ("64:ff9b::1.2.3.4", "64:ff9b::102:304"),
            ("::0.0.0.1", "::1"),
            ("::1:0:0", "::1:0:0"),
            ("ABCD::", "abcd::"),
            ("::00001", "::1"),
            ("::000000000000001", "::1"),
            ("1:2:3:4:5:6:7:8", "1:2:3:4:5:6:7:8"),
            ("255.255.255.255", "255.255.255.255"),
        ] {
            assert_eq!(text(given).as_deref(), Some(printed), "{given}");
        }
    }

    #[test]
    fn refuses_what_is_not_an_address() {
        for bad in [
            "",
            "not an ip",
            "010.1.1.1",
            "00.0.0.1",
            "1.2.3.04",
            "1.2.3",
            "1.2.3.4.5",
            "1.2.3.256",
            "12345",
            "1.2.3.4/24",
            " 1.2.3.4",
            "1.2.3.4 ",
            "1::2::3",
            "[::1]",
            "0x1.2.3.4",
            "1:2:3:4:5:6:7:8:9",
            "12345::1",
            ":1",
            "::1.2.3",
            "1.2.3.4::",
            "1.2.3.+4",
            "１.2.3.4",
            ":::1",
            "fe80::1%",
            "::ffff:1.2.3.4:1",
            "1.2.3.4:1::",
            "1:2:3:4:5:6:7",
            "a.b.c.d",
            "%eth0",
        ] {
            assert_eq!(text(bad), None, "{bad}");
        }
    }

    #[test]
    fn keys_order_as_addresses() {
        let mut list = [
            "fe80::1",
            "10.0.0.1",
            "::",
            "2001:db8::1",
            "1.2.3.4",
            "::1:0:0:0",
            "9.255.255.255",
        ]
        .map(|s| key(&parse(s).unwrap()));
        list.sort();
        let printed: Vec<String> = list.iter().map(|k| key_text(k)).collect();
        assert_eq!(
            printed,
            [
                "::",
                "1.2.3.4",
                "9.255.255.255",
                "10.0.0.1",
                "::1:0:0:0",
                "2001:db8::1",
                "fe80::1"
            ]
        );
        assert_eq!(key_addr(&list[0]), Some(MIN));
        assert_eq!(key_text("not a key"), "not a key");
    }

    #[test]
    fn cidr_blocks() {
        let block = |m: &str| cidr(m).map(|(a, b)| (format(&a), format(&b)));
        assert_eq!(block("10.1.2.3/8"), Ok(("10.0.0.0".into(), "10.255.255.255".into())));
        assert_eq!(block("0.0.0.0/0"), Ok(("0.0.0.0".into(), "255.255.255.255".into())));
        assert_eq!(block("1.2.3.4/032"), Ok(("1.2.3.4".into(), "1.2.3.4".into())));
        assert_eq!(block("1.2.3.4/+32"), Ok(("1.2.3.4".into(), "1.2.3.4".into())));
        assert_eq!(
            block("2001:db8::/32"),
            Ok(("2001:db8::".into(), "2001:db8:ffff:ffff:ffff:ffff:ffff:ffff".into()))
        );
        assert_eq!(cidr("::/0"), Ok((MIN, [0xff; 16])));
        assert!(block("1.2.3.4/33")
            .unwrap_err()
            .starts_with("Illegal prefix length [33]"));
        assert!(block("1.2.3.4/-1")
            .unwrap_err()
            .starts_with("Illegal prefix length [-1]"));
        assert!(block("::/129").unwrap_err().starts_with("Illegal prefix length [129]"));
        assert!(block("::ffff:1.2.3.0/120")
            .unwrap_err()
            .starts_with("CIDR notation is not allowed"));
        assert_eq!(
            block("1.2.3.4/").unwrap_err(),
            "Expected [ip/prefix] but was [1.2.3.4/]"
        );
        assert_eq!(
            block("1.2.3.4/8/8").unwrap_err(),
            "Expected [ip/prefix] but was [1.2.3.4/8/8]"
        );
        assert_eq!(block("1.2.3.4").unwrap_err(), "Expected [ip/prefix] but was [1.2.3.4]");
        assert_eq!(block("1.2.3.4/a").unwrap_err(), "For input string: \"a\"");
        assert_eq!(block("bad/8").unwrap_err(), "'bad' is not an IP string literal.");
    }

    #[test]
    fn next_address() {
        assert_eq!(
            next_up(&parse("10.255.255.255").unwrap())
                .map(|a| format(&a))
                .as_deref(),
            Some("11.0.0.0")
        );
        assert_eq!(
            next_up(&parse("255.255.255.255").unwrap())
                .map(|a| format(&a))
                .as_deref(),
            Some("::1:0:0:0")
        );
        assert_eq!(next_up(&[0xff; 16]), None);
    }
}
