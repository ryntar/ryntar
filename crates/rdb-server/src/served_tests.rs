//! Requests to the APIs that came with 1.7, with the answers of Elasticsearch 9.5.7 (`testdata/es_recorded_*.jsonl`).
use crate::api::Server;
use crate::btree::BTreeMap;
use crate::http::{Request, Response};
use serde_json::{json, Value as J};

fn send(s: &Server, method: &str, url: &str, body: &str) -> Response {
    let (path, q) = url.split_once('?').unwrap_or((url, ""));
    let pairs = q.split('&').filter(|x| !x.is_empty());
    s.handle(&Request {
        method: method.into(),
        path: path.into(),
        query: pairs
            .map(|kv| kv.split_once('=').unwrap_or((kv, "")))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        headers: vec![],
        body: body.as_bytes().to_vec(),
    })
}

/// Without what differs from run to run.
fn plain(v: &mut J) {
    match v {
        J::Object(o) => {
            for k in [
                "took",
                "uuid",
                "creation_date",
                "version",
                "_seq_no",
                "node",
                "index_uuid",
            ] {
                o.remove(k);
            }
            // (of a change of synonyms: the nodes, and the shards of all indices there are)
            if let Some(details) = o.get_mut("reload_details").and_then(J::as_array_mut) {
                details.sort_by_key(|d| d["index"].to_string());
                details.iter_mut().for_each(|d| d["reloaded_node_ids"] = json!([]));
                o.remove("_shards");
            }
            if let Some(J::String(why)) = o.get_mut("reason") {
                if let Some((before, names)) = why.split_once("in the following indices: ") {
                    let mut names: Vec<&str> = names.split(", ").collect();
                    names.sort();
                    *why = format!("{before}{}", names.join(", "));
                }
            }
            o.values_mut().for_each(plain);
        }
        J::Array(a) => a.iter_mut().for_each(plain),
        _ => {}
    }
}

/// Sends all of `lines`, and compares the answers; `known`: the lines that are answered in another way, by their numbers.
fn replay(lines: &str, known: &[usize]) {
    let s = crate::oracle::server();
    let (mut bad, mut same) = (String::new(), vec![]);
    for (n, line) in lines.lines().enumerate() {
        let of: J = crate::jsonin::from_str(line).unwrap();
        let (m, p, b) = (
            of["m"].as_str().unwrap(),
            of["p"].as_str().unwrap(),
            of["b"].as_str().unwrap(),
        );
        let r = send(&s, m, p, b);
        if of.get("r").is_none() && of.get("tile").is_none() {
            let same = m == "DELETE" || r.status as u64 == of["s"].as_u64().unwrap();
            assert!(same, "{line}: {} {:?}", r.status, r.tree());
            continue;
        }
        let (mut got, mut want) = match of.get("tile") {
            Some(t) => {
                use base64::Engine;
                let t = base64::engine::general_purpose::STANDARD
                    .decode(t.as_str().unwrap())
                    .unwrap();
                let got = match r.content_type.contains("tile") {
                    true => tile(&r.body),
                    false => r.tree().unwrap(),
                };
                (got, tile(&t))
            }
            None => (r.tree().unwrap_or(J::Null), of["r"].clone()),
        };
        plain(&mut got);
        plain(&mut want);
        if r.status as u64 == of["s"].as_u64().unwrap() && got == want {
            same.push(n + 1);
        } else if !known.contains(&(n + 1)) {
            bad += &format!(
                "{} {m} {p} {b}\n  is   {} {got}\n  want {} {want}\n",
                n + 1,
                r.status,
                of["s"]
            );
        }
    }
    let stale: Vec<&usize> = known.iter().filter(|n| same.contains(n)).collect();
    assert!(
        bad.is_empty() && stale.is_empty(),
        "no longer different: {stale:?}\n{bad}"
    );
}

fn varint(b: &mut &[u8]) -> u64 {
    let (mut n, mut at) = (0, 0);
    loop {
        let c = b[0];
        *b = &b[1..];
        n |= ((c & 127) as u64) << at;
        at += 7;
        if c < 128 {
            return n;
        }
    }
}

/// The fields of a message: numbers, or bytes.
fn message(mut b: &[u8]) -> Vec<(u64, u64, &[u8])> {
    let mut out = vec![];
    while !b.is_empty() {
        let key = varint(&mut b);
        let (n, len) = match key & 7 {
            0 => (varint(&mut b), 0),
            1 => (0, 8),
            5 => (0, 4),
            _ => (0, varint(&mut b) as usize),
        };
        out.push((key >> 3, n, &b[..len]));
        b = &b[len..];
    }
    out
}

fn signed(n: u64) -> i64 {
    (n >> 1) as i64 ^ -((n & 1) as i64)
}

/// The layers of a tile, their features with tags, and the geometry as the commands with absolute places.
fn tile(b: &[u8]) -> J {
    let mut layers = serde_json::Map::new();
    for (_, _, layer) in message(b) {
        let (mut name, mut extent, mut keys, mut values, mut raw) = (String::new(), 0, vec![], vec![], vec![]);
        for (f, n, b) in message(layer) {
            match f {
                1 => name = String::from_utf8(b.into()).unwrap(),
                2 => raw.push(b),
                3 => keys.push(String::from_utf8(b.into()).unwrap()),
                4 => values.push(match message(b)[0] {
                    (1, _, b) => json!(String::from_utf8(b.into()).unwrap()),
                    (2, _, b) => json!({"float": f32::from_le_bytes(b.try_into().unwrap()).to_string()}),
                    (3, _, b) => json!({"double": f64::from_le_bytes(b.try_into().unwrap()).to_string()}),
                    (6, n, _) => json!({"int": signed(n)}),
                    (7, n, _) => json!(n == 1),
                    other => panic!("a value {other:?}"),
                }),
                5 => extent = n,
                _ => {}
            }
        }
        let features = raw.iter().map(|b| {
            let (mut tags, mut kind, mut places) = (BTreeMap::new(), 0, vec![]);
            for (f, n, mut b) in message(b) {
                match f {
                    2 => {
                        while !b.is_empty() {
                            let k = varint(&mut b) as usize;
                            tags.insert(keys[k].clone(), values[varint(&mut b) as usize].clone());
                        }
                    }
                    3 => kind = n,
                    4 => {
                        let mut at = (0, 0);
                        while !b.is_empty() {
                            let c = varint(&mut b);
                            places.push(json!(["", "M", "L", "", "", "", "", "Z"][c as usize & 7]));
                            for _ in 0..if c & 7 == 7 { 0 } else { c >> 3 } {
                                at.0 += signed(varint(&mut b));
                                at.1 += signed(varint(&mut b));
                                places.push(json!([at.0, at.1]));
                            }
                        }
                    }
                    _ => {}
                }
            }
            if kind == 3 {
                // (a ring is the same wherever it begins)
                let rings = places.split(|p| p == "Z").filter(|r| !r.is_empty());
                let rings = rings.map(|r| {
                    let mut r: Vec<J> = r.iter().filter(|p| p.is_array()).cloned().collect();
                    let least = (0..r.len()).min_by_key(|i| (r[*i][0].as_i64(), r[*i][1].as_i64()));
                    r.rotate_left(least.unwrap_or(0));
                    json!(r)
                });
                places = rings.collect();
            }
            json!({"tags": tags, "kind": kind, "at": places})
        });
        let features: Vec<J> = features.collect();
        layers.insert(name, json!({"extent": extent, "features": features}));
    }
    layers.into()
}

#[test]
fn synonyms() {
    // (an index that is not lenient about sets with rules that cannot be read, or that are not there, is not made, where
    // Elasticsearch makes one whose shards do not start; the words of errors of a parser)
    let refused = [48, 49, 54, 69, 70, 104, 156, 175, 176, 186, 187, 189];
    replay(include_str!("testdata/es_recorded_synonyms.jsonl"), &refused);
}

#[test]
fn rank_eval() {
    // (a template that is not there; the words and places of errors of a parser; a template in painless; `collapse` with
    // `rescore`; text behind the body)
    let known = [65, 67, 74, 106, 126, 138, 143, 145, 146];
    replay(include_str!("testdata/es_recorded_rank_eval.jsonl"), &known);
}

#[test]
fn msearch_template() {
    // (a search of all indices there are; the words of errors of a parser; the last digit of a number explained; text
    // behind a rendered search)
    let known = [11, 20, 21, 25, 26];
    replay(include_str!("testdata/es_recorded_msearch_template.jsonl"), &known);
}

#[test]
fn mtermvectors() {
    // (fields without stored vectors that nobody named; options that are refused; `null` for a name; a pattern)
    let known = [11, 12, 14, 15, 28, 30, 31, 32, 34, 35, 37, 38];
    replay(include_str!("testdata/es_recorded_mtermvectors.jsonl"), &known);
}

#[test]
fn tiles() {
    // labels of shapes whose centre is outside of them (18, 79 to 85, 142, 143); a point more or less of a shape made
    // simpler (84 to 87); the words of errors
    let known = [18, 38, 48, 79, 81, 83, 84, 85, 86, 87, 101, 112, 131, 137, 142, 143];
    replay(include_str!("testdata/es_recorded_tiles.jsonl"), &known);
}
