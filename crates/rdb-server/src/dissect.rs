//! The patterns of the `dissect` processor, as Elasticsearch's `DissectParser` reads and matches them: `%{a} %{b}`
//! with the text between the keys as it stands.
//!
//! `%{}` and `%{?name}` take a part and drop it, `%{+a}` appends to `a` (`%{+a/2}`: as its second part), `%{*k}` and
//! `%{&k}` are the name and the value of a field, and `->` after a key takes any number of the delimiters that follow.

#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    Plain,
    Skip,
    /// the place among the parts, if one is given
    Append(Option<u32>),
    Name,
    Value,
}

struct Key {
    name: String,
    kind: Kind,
    padded: bool,
    /// the text after it
    until: String,
}

pub struct Dissect {
    pattern: String,
    lead: String,
    keys: Vec<Key>,
}

/// No pattern anyone writes has more keys.
const MAX_KEYS: usize = 1000;

fn key(text: &str, until: &str) -> Result<Key, String> {
    let (name, padded) = match text.strip_suffix("->") {
        Some(n) => (n, true),
        None => (text, false),
    };
    let unknown = || format!("Unable to parse key: {text} Reason: The key name could not be determined");
    let (kind, name) = match name.as_bytes().first() {
        None => (Kind::Skip, ""),
        Some(b'?') => (Kind::Skip, &name[1..]),
        Some(b'*') => (Kind::Name, &name[1..]),
        Some(b'&') => (Kind::Value, &name[1..]),
        Some(b'+') => match name[1..].split_once('/') {
            None => (Kind::Append(None), &name[1..]),
            Some((name, place)) => {
                let digits = !place.is_empty() && place.bytes().all(|b| b.is_ascii_digit());
                let place = place.parse().ok().filter(|_| digits).ok_or_else(unknown)?;
                (Kind::Append(Some(place)), name)
            }
        },
        Some(_) => (Kind::Plain, name),
    };
    if (name.is_empty() && kind != Kind::Skip) || name.contains('/') {
        return Err(unknown());
    }
    if name.starts_with(['?', '*', '&', '+']) {
        return Err(format!(
            "Unable to parse key: {text} Reason: multiple modifiers are not allowed."
        ));
    }
    Ok(Key {
        name: name.into(),
        kind,
        padded,
        until: until.into(),
    })
}

impl Dissect {
    pub fn parse(pattern: &str) -> Result<Dissect, String> {
        let wrong = |why: &str| format!("Unable to parse pattern: {pattern} Reason: {why}");
        let none = || wrong("Unable to find any keys or delimiters.");
        let (lead, mut rest) = pattern.split_at(pattern.find("%{").ok_or_else(none)?);
        let mut keys = Vec::new();
        while let Some(r) = rest.strip_prefix("%{") {
            let end = r.find('}').ok_or_else(none)?;
            let after = &r[end + 1..];
            let (until, next) = after.split_at(after.find("%{").unwrap_or(after.len()));
            keys.push(key(&r[..end], until)?);
            if keys.len() > MAX_KEYS {
                return Err(wrong(&format!("it has more than [{MAX_KEYS}] keys")));
            }
            rest = next;
        }
        // (`%{a} %{+a}`: the first part is appended to like the others)
        let appended: Vec<String> = keys
            .iter()
            .filter(|k: &&Key| matches!(k.kind, Kind::Append(_)))
            .map(|k| k.name.clone())
            .collect();
        for k in &mut keys {
            if k.kind == Kind::Plain && appended.contains(&k.name) {
                k.kind = Kind::Append(None);
            }
        }
        let count = |name: &str, kind: Kind| (keys.iter()).filter(|k| k.kind == kind && k.name == name).count();
        for k in &keys {
            if matches!(k.kind, Kind::Name | Kind::Value)
                && (count(&k.name, Kind::Name), count(&k.name, Kind::Value)) != (1, 1)
            {
                return Err(wrong(&format!(
                    "Found invalid key/reference associations: '{}' Please ensure each '*<key>' is matched with a matching '&<key>",
                    k.name
                )));
            }
        }
        Ok(Dissect {
            pattern: pattern.into(),
            lead: lead.into(),
            keys,
        })
    }

    /// The parts of `text` between the delimiters, one for each key; `None` when it does not have them all.
    fn parts<'t>(&self, text: &'t str) -> Option<Vec<&'t str>> {
        let mut out = Vec::with_capacity(self.keys.len());
        // (a text of nothing but what comes first is no match, but for an empty one)
        let rest = text.strip_prefix(&*self.lead).filter(|r| !r.is_empty())?;
        let mut at = text.len() - rest.len();
        let mut n = 0;
        while let Some(k) = self.keys.get(n) {
            if k.until.is_empty() {
                // the last key has the rest; two keys with nothing between them match nothing
                out.push(&text[at..]);
                break;
            }
            // (the last delimiter may be missing: then the key before it is, too)
            let Some(end) = text[at..].find(&*k.until).map(|i| at + i) else {
                break;
            };
            out.push(&text[at..end]);
            at = end + k.until.len();
            // the same delimiter again: an empty part each, or padding
            let mut last = n;
            while text[at..].starts_with(&*k.until) {
                if self.keys[last].padded {
                    at += k.until.len();
                    continue;
                }
                let Some(_) = self.keys.get(last + 1) else { break };
                at += k.until.len();
                last += 1;
                out.push("");
            }
            n = last + 1;
        }
        (out.len() == self.keys.len()).then_some(out)
    }

    /// The names a text is taken apart into, each once.
    pub fn names(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        for k in self.keys.iter().filter(|k| k.kind != Kind::Skip) {
            if !out.contains(&k.name) {
                out.push(k.name.clone());
            }
        }
        out
    }

    /// The fields of a match and their values. `between`: what goes between appended parts.
    pub fn fields(&self, text: &str, between: &str) -> Result<Vec<(String, String)>, String> {
        if text.is_empty() {
            return Ok(Vec::new());
        }
        let parts = self.parts(text).ok_or_else(|| {
            format!(
                "Unable to find match for dissect pattern: {} against source: {text}",
                self.pattern
            )
        })?;
        crate::memgov::made(text.len() + 128 * parts.len(), "<ingest>");
        let mut out: Vec<(String, String)> = Vec::new();
        let mut appended: Vec<(&str, Vec<(Option<u32>, &str)>)> = Vec::new();
        for (k, part) in self.keys.iter().zip(&parts) {
            match k.kind {
                Kind::Skip | Kind::Value => {}
                Kind::Plain => match out.iter_mut().find(|(n, _)| *n == k.name) {
                    Some(o) => o.1 = part.to_string(),
                    None => out.push((k.name.to_string(), part.to_string())),
                },
                Kind::Name => {
                    let value = self.keys.iter().position(|v| v.kind == Kind::Value && v.name == k.name);
                    let value = value.map_or("", |v| parts[v]);
                    out.push((part.to_string(), value.to_string()));
                }
                Kind::Append(place) => {
                    let part = (place, *part);
                    match appended.iter_mut().find(|(n, _)| *n == k.name) {
                        Some((_, l)) => l.push(part),
                        None => appended.push((&k.name, vec![part])),
                    }
                }
            }
        }
        for (name, mut l) in appended {
            l.sort_by_key(|p| p.0);
            crate::memgov::made(between.len().saturating_mul(l.len()), "<ingest>");
            let l: Vec<&str> = l.into_iter().map(|p| p.1).collect();
            out.push((name.to_string(), l.join(between)));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::Dissect;

    fn fields(pattern: &str, text: &str, between: &str) -> Result<String, String> {
        let l = Dissect::parse(pattern)?.fields(text, between)?;
        Ok(l.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(";"))
    }

    /// What Elasticsearch 9.5.7 answered.
    #[test]
    fn as_elasticsearch() {
        for (pattern, text, to) in [
            ("%{a} - %{b} [%{c}]", "1 - x [y z]", "a=1;b=x;c=y z"),
            ("%{*k}=%{&k}", "color=red", "color=red"),
            ("%{*k1}=%{&k1} %{*k2}=%{&k2}", "a=1 b=2", "a=1;b=2"),
            ("%{+a/2} %{+a/1}", "x y", "a=y-x"),
            ("%{a} %{+a}", "x y", "a=x-y"),
            ("%{?s} %{} %{b}", "x y z", "b=z"),
            ("%{a->} %{b}", "x    y", "a=x;b=y"),
            ("%{->} %{b}", "x    y", "b=y"),
            ("%{a} %{a}", "x y", "a=y"),
            ("%{a} %{b}", " y", "a=;b=y"),
            ("%{a},%{b},%{c}", "1,,3", "a=1;b=;c=3"),
            ("[%{a}] %{b}", "[x] y", "a=x;b=y"),
        ] {
            assert_eq!(fields(pattern, text, "-").unwrap(), to, "{pattern}");
        }
        for (pattern, text) in [("%{a}%{b}", "ab"), ("%{a}-%{b}", "xy"), ("[%{a}", "x")] {
            assert!(
                fields(pattern, text, "")
                    .unwrap_err()
                    .starts_with("Unable to find match"),
                "{pattern}"
            );
        }
        for pattern in [
            "%{*k}=%{v}",
            "%{&k}=%{v}",
            "%{?k}=%{&k}",
            "abc",
            "",
            "%{a",
            "%{+a/x} %{b}",
            "%{a/1} %{b}",
            "%{+}",
        ] {
            assert!(Dissect::parse(pattern).is_err(), "{pattern}");
        }
    }
}
