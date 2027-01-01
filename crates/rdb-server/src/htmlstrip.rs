//! The text of an HTML document as Lucene's `HTMLStripCharFilter` gives it: tags, comments, scripts and styles go, a tag
//! that is not one of a few inside a line leaves a line feed, and character entities are decoded.

/// Tags that leave nothing: all others leave a line feed.
const INLINE: [&str; 31] = [
    "a", "abbr", "acronym", "b", "basefont", "bdo", "big", "cite", "code", "dfn", "em", "font", "i", "img", "input",
    "kbd", "label", "q", "s", "samp", "select", "small", "span", "strike", "strong", "sub", "sup", "textarea", "tt",
    "u", "var",
];

/// The entities of HTML 4, sorted (a no-break space is a space here).
#[rustfmt::skip]
const ENTITIES: &[(&str, u32)] = &[
    ("AElig", 0xc6), ("AMP", 0x26), ("Aacute", 0xc1), ("Acirc", 0xc2), ("Agrave", 0xc0), ("Alpha", 0x391),
    ("Aring", 0xc5), ("Atilde", 0xc3), ("Auml", 0xc4), ("Beta", 0x392), ("COPY", 0xa9), ("Ccedil", 0xc7),
    ("Chi", 0x3a7), ("Dagger", 0x2021), ("Delta", 0x394), ("ETH", 0xd0), ("Eacute", 0xc9), ("Ecirc", 0xca),
    ("Egrave", 0xc8), ("Epsilon", 0x395), ("Eta", 0x397), ("Euml", 0xcb), ("GT", 0x3e), ("Gamma", 0x393),
    ("Iacute", 0xcd), ("Icirc", 0xce), ("Igrave", 0xcc), ("Iota", 0x399), ("Iuml", 0xcf), ("Kappa", 0x39a),
    ("LT", 0x3c), ("Lambda", 0x39b), ("Mu", 0x39c), ("Ntilde", 0xd1), ("Nu", 0x39d), ("OElig", 0x152),
    ("Oacute", 0xd3), ("Ocirc", 0xd4), ("Ograve", 0xd2), ("Omega", 0x3a9), ("Omicron", 0x39f),
    ("Oslash", 0xd8), ("Otilde", 0xd5), ("Ouml", 0xd6), ("Phi", 0x3a6), ("Pi", 0x3a0), ("Prime", 0x2033),
    ("Psi", 0x3a8), ("QUOT", 0x22), ("REG", 0xae), ("Rho", 0x3a1), ("Scaron", 0x160), ("Sigma", 0x3a3),
    ("THORN", 0xde), ("Tau", 0x3a4), ("Theta", 0x398), ("Uacute", 0xda), ("Ucirc", 0xdb), ("Ugrave", 0xd9),
    ("Upsilon", 0x3a5), ("Uuml", 0xdc), ("Xi", 0x39e), ("Yacute", 0xdd), ("Yuml", 0x178), ("Zeta", 0x396),
    ("aacute", 0xe1), ("acirc", 0xe2), ("acute", 0xb4), ("aelig", 0xe6), ("agrave", 0xe0),
    ("alefsym", 0x2135), ("alpha", 0x3b1), ("amp", 0x26), ("and", 0x2227), ("ang", 0x2220), ("apos", 0x27),
    ("aring", 0xe5), ("asymp", 0x2248), ("atilde", 0xe3), ("auml", 0xe4), ("bdquo", 0x201e), ("beta", 0x3b2),
    ("brvbar", 0xa6), ("bull", 0x2022), ("cap", 0x2229), ("ccedil", 0xe7), ("cedil", 0xb8), ("cent", 0xa2),
    ("chi", 0x3c7), ("circ", 0x2c6), ("clubs", 0x2663), ("cong", 0x2245), ("copy", 0xa9), ("crarr", 0x21b5),
    ("cup", 0x222a), ("curren", 0xa4), ("dArr", 0x21d3), ("dagger", 0x2020), ("darr", 0x2193), ("deg", 0xb0),
    ("delta", 0x3b4), ("diams", 0x2666), ("divide", 0xf7), ("eacute", 0xe9), ("ecirc", 0xea),
    ("egrave", 0xe8), ("empty", 0x2205), ("emsp", 0x2003), ("ensp", 0x2002), ("epsilon", 0x3b5),
    ("equiv", 0x2261), ("eta", 0x3b7), ("eth", 0xf0), ("euml", 0xeb), ("euro", 0x20ac), ("exist", 0x2203),
    ("fnof", 0x192), ("forall", 0x2200), ("frac12", 0xbd), ("frac14", 0xbc), ("frac34", 0xbe),
    ("frasl", 0x2044), ("gamma", 0x3b3), ("ge", 0x2265), ("gt", 0x3e), ("hArr", 0x21d4), ("harr", 0x2194),
    ("hearts", 0x2665), ("hellip", 0x2026), ("iacute", 0xed), ("icirc", 0xee), ("iexcl", 0xa1),
    ("igrave", 0xec), ("image", 0x2111), ("infin", 0x221e), ("int", 0x222b), ("iota", 0x3b9),
    ("iquest", 0xbf), ("isin", 0x2208), ("iuml", 0xef), ("kappa", 0x3ba), ("lArr", 0x21d0),
    ("lambda", 0x3bb), ("lang", 0x2329), ("laquo", 0xab), ("larr", 0x2190), ("lceil", 0x2308),
    ("ldquo", 0x201c), ("le", 0x2264), ("lfloor", 0x230a), ("lowast", 0x2217), ("loz", 0x25ca),
    ("lrm", 0x200e), ("lsaquo", 0x2039), ("lsquo", 0x2018), ("lt", 0x3c), ("macr", 0xaf), ("mdash", 0x2014),
    ("micro", 0xb5), ("middot", 0xb7), ("minus", 0x2212), ("mu", 0x3bc), ("nabla", 0x2207), ("nbsp", 0x20),
    ("ndash", 0x2013), ("ne", 0x2260), ("ni", 0x220b), ("not", 0xac), ("notin", 0x2209), ("nsub", 0x2284),
    ("ntilde", 0xf1), ("nu", 0x3bd), ("oacute", 0xf3), ("ocirc", 0xf4), ("oelig", 0x153), ("ograve", 0xf2),
    ("oline", 0x203e), ("omega", 0x3c9), ("omicron", 0x3bf), ("oplus", 0x2295), ("or", 0x2228),
    ("ordf", 0xaa), ("ordm", 0xba), ("oslash", 0xf8), ("otilde", 0xf5), ("otimes", 0x2297), ("ouml", 0xf6),
    ("para", 0xb6), ("part", 0x2202), ("permil", 0x2030), ("perp", 0x22a5), ("phi", 0x3c6), ("pi", 0x3c0),
    ("piv", 0x3d6), ("plusmn", 0xb1), ("pound", 0xa3), ("prime", 0x2032), ("prod", 0x220f), ("prop", 0x221d),
    ("psi", 0x3c8), ("quot", 0x22), ("rArr", 0x21d2), ("radic", 0x221a), ("rang", 0x232a), ("raquo", 0xbb),
    ("rarr", 0x2192), ("rceil", 0x2309), ("rdquo", 0x201d), ("real", 0x211c), ("reg", 0xae),
    ("rfloor", 0x230b), ("rho", 0x3c1), ("rlm", 0x200f), ("rsaquo", 0x203a), ("rsquo", 0x2019),
    ("sbquo", 0x201a), ("scaron", 0x161), ("sdot", 0x22c5), ("sect", 0xa7), ("shy", 0xad), ("sigma", 0x3c3),
    ("sigmaf", 0x3c2), ("sim", 0x223c), ("spades", 0x2660), ("sub", 0x2282), ("sube", 0x2286),
    ("sum", 0x2211), ("sup", 0x2283), ("sup1", 0xb9), ("sup2", 0xb2), ("sup3", 0xb3), ("supe", 0x2287),
    ("szlig", 0xdf), ("tau", 0x3c4), ("there4", 0x2234), ("theta", 0x3b8), ("thetasym", 0x3d1),
    ("thinsp", 0x2009), ("thorn", 0xfe), ("tilde", 0x2dc), ("times", 0xd7), ("trade", 0x2122),
    ("uArr", 0x21d1), ("uacute", 0xfa), ("uarr", 0x2191), ("ucirc", 0xfb), ("ugrave", 0xf9), ("uml", 0xa8),
    ("upsih", 0x3d2), ("upsilon", 0x3c5), ("uuml", 0xfc), ("weierp", 0x2118), ("xi", 0x3be),
    ("yacute", 0xfd), ("yen", 0xa5), ("yuml", 0xff), ("zeta", 0x3b6), ("zwj", 0x200d), ("zwnj", 0x200c),
];

fn space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n' | 0x0c)
}

fn find(s: &str, from: usize, what: &str) -> Option<usize> {
    s.get(from..)?.find(what).map(|i| from + i)
}

/// `text` without its markup. A text without `<` or without `>` is left as it is.
pub fn strip(text: &str) -> String {
    if !text.contains('<') || !text.contains('>') {
        return text.to_string();
    }
    let b = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut places = Places::default();
    let mut i = 0;
    while i < b.len() {
        let next = b[i..]
            .iter()
            .position(|c| matches!(c, b'<' | b'&'))
            .map_or(b.len(), |n| i + n);
        out.push_str(&text[i..next]);
        i = next;
        match b.get(i) {
            Some(b'&') => match entity(text, i) {
                Some((c, end)) => {
                    out.push(c);
                    i = end;
                }
                None => {
                    out.push('&');
                    i += 1;
                }
            },
            Some(_) => match markup(text, i, &mut out, &mut places) {
                Some(end) => i = end,
                None => {
                    out.push('<');
                    i += 1;
                }
            },
            None => {}
        }
    }
    out
}

/// What the `<` at `i` begins: its end, with what it leaves in `out`. `None`: it is text.
fn markup(text: &str, i: usize, out: &mut String, places: &mut Places) -> Option<usize> {
    let b = text.as_bytes();
    let rest = &text[i..];
    if rest.starts_with("<!--") {
        return Some(find(text, i + 4, "-->").map_or(b.len(), |e| e + 3));
    }
    if rest.starts_with("<![CDATA[") {
        let from = i + 9;
        let end = find(text, from, "]]>");
        out.push_str(&text[from..end.unwrap_or(b.len())]);
        return Some(end.map_or(b.len(), |e| e + 3));
    }
    if rest.starts_with("<!") {
        return places.next(b, b'>', i + 2).map(|e| e + 1);
    }
    if rest.starts_with("<?") {
        let e = places.next(b, b'>', i + 2)?;
        return (e > i + 2 && b[e - 1] == b'?').then_some(e + 1);
    }
    let mut at = i + 1;
    let closing = b.get(at) == Some(&b'/');
    at += usize::from(closing);
    while b.get(at).copied().is_some_and(space) {
        at += 1;
    }
    let first = text[at..].chars().next()?;
    if !(first.is_alphabetic() || matches!(first, '_' | ':')) {
        return None;
    }
    let name = |c: char| c.is_alphanumeric() || matches!(c, '_' | ':' | '-' | '.');
    let end = text[at..].find(|c| !name(c)).map_or(b.len(), |n| at + n);
    let tag = text[at..end].to_lowercase();
    if closing {
        let mut e = end;
        while b.get(e).copied().is_some_and(space) {
            e += 1;
        }
        if b.get(e) != Some(&b'>') {
            return None;
        }
        leaves(&tag, out);
        return Some(e + 1);
    }
    for script in ["script", "style"] {
        if tag.starts_with(script) {
            let from = places.next(b, b'>', at)? + 1;
            return Some(match closed(text, from, script) {
                Some(e) => {
                    out.push('\n');
                    e
                }
                None => b.len(),
            });
        }
    }
    let e = tag_end(b, end, places)?;
    leaves(&tag, out);
    Some(e)
}

fn leaves(tag: &str, out: &mut String) {
    if !INLINE.contains(&tag) {
        out.push('\n');
    }
}

/// Where some characters of a text are. (A tag that is none is read once more as text, as often as there are `<`: what
/// was looked for behind it is not looked for again.)
#[derive(Default)]
struct Places {
    /// `>`, `"` and `'`, each looked up when it is asked for first
    of: [Option<roaring::RoaringBitmap>; 3],
    /// where a value in quotes ended in a tag that does not end
    open: std::collections::HashSet<usize>,
}

impl Places {
    /// The next `c` from `from` on.
    fn next(&mut self, b: &[u8], c: u8, from: usize) -> Option<usize> {
        let k = match c {
            b'>' => 0,
            b'"' => 1,
            _ => 2,
        };
        // (most are near)
        let near = b.get(from..)?;
        if let Some(n) = near.iter().take(64).position(|x| *x == c) {
            return Some(from + n);
        }
        let all = self.of[k].get_or_insert_with(|| {
            let at = b.iter().enumerate().filter(|(_, x)| **x == c);
            at.map_while(|(i, _)| u32::try_from(i).ok()).collect()
        });
        all.range(u32::try_from(from).ok()?..).next().map(|i| i as usize)
    }
}

/// The end of a tag whose name ends at `at`: a value in quotes may have `>` and `<` in it.
fn tag_end(b: &[u8], mut at: usize, places: &mut Places) -> Option<usize> {
    let mut passed = Vec::new();
    let end = loop {
        match b.get(at) {
            None | Some(b'<') => break None,
            Some(b'>') => break Some(at + 1),
            Some(b'=') => {
                at += 1;
                while b.get(at).copied().is_some_and(space) {
                    at += 1;
                }
                if let Some(quote @ (b'"' | b'\'')) = b.get(at) {
                    // (without a second one it is a character like others)
                    match places.next(b, *quote, at + 1) {
                        None => at += 1,
                        Some(e) => {
                            at = e + 1;
                            // (from here on it goes as it went)
                            if places.open.contains(&at) {
                                break None;
                            }
                            passed.push(at);
                        }
                    }
                }
            }
            Some(_) => at += 1,
        }
    };
    if end.is_none() {
        places.open.extend(passed);
    }
    end
}

/// The end of a script or a style after its closing tag. One inside a comment does not close it.
fn closed(text: &str, mut at: usize, tag: &str) -> Option<usize> {
    let b = text.as_bytes();
    loop {
        at = find(text, at, "<")?;
        if text[at..].starts_with("<!--") {
            at = find(text, at + 4, "-->")? + 3;
            continue;
        }
        at += 1;
        if b.get(at) != Some(&b'/') {
            continue;
        }
        let mut e = at + 1;
        while b.get(e).copied().is_some_and(space) {
            e += 1;
        }
        if !b
            .get(e..e + tag.len())
            .is_some_and(|n| n.eq_ignore_ascii_case(tag.as_bytes()))
        {
            continue;
        }
        e += tag.len();
        while b.get(e).copied().is_some_and(space) {
            e += 1;
        }
        if b.get(e) == Some(&b'>') {
            return Some(e + 1);
        }
    }
}

/// The character of the entity at `i` and where it ends: it needs its semicolon, but for one at the end of the text.
fn entity(text: &str, i: usize) -> Option<(char, usize)> {
    if text.as_bytes().get(i + 1) == Some(&b'#') {
        let (code, end) = number(text, i)?;
        if !(0xD800..0xE000).contains(&code) {
            return Some((char::from_u32(code)?, end));
        }
        // the two halves of a character above U+FFFF, each an entity
        if code < 0xDC00 {
            if let Some((low @ 0xDC00..0xE000, end)) = number(text, end) {
                return Some((char::from_u32(0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00))?, end));
            }
        }
        return Some((char::REPLACEMENT_CHARACTER, end));
    }
    let (name, end) = word(text, i + 1, 10, |b| b.is_ascii_alphanumeric())?;
    let at = ENTITIES.binary_search_by(|e| e.0.cmp(name)).ok()?;
    Some((char::from_u32(ENTITIES[at].1)?, end))
}

/// The number of `&#65;` or `&#x41;` at `i`, and where it ends.
fn number(text: &str, i: usize) -> Option<(u32, usize)> {
    let rest = text.get(i..)?.strip_prefix("&#")?;
    let (digits, end, radix) = if rest.starts_with(['x', 'X']) {
        let (d, e) = word(text, i + 3, 6, |b| b.is_ascii_hexdigit())?;
        (d, e, 16)
    } else {
        let (d, e) = word(text, i + 2, 7, |b| b.is_ascii_digit())?;
        (d, e, 10)
    };
    let code = u32::from_str_radix(digits, radix).ok()?;
    (code <= 0x10FFFF).then_some((code, end))
}

fn word(text: &str, from: usize, most: usize, of: impl Fn(u8) -> bool) -> Option<(&str, usize)> {
    let b = text.as_bytes().get(from..)?;
    let n = b.iter().take(most + 1).take_while(|c| of(**c)).count();
    let word = &text[from..from + n];
    (n > 0 && n <= most).then_some(())?;
    match b.get(n) {
        None => Some((word, from + n)),
        Some(b';') => Some((word, from + n + 1)),
        Some(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::strip;

    /// What Elasticsearch 9.5.7 answered.
    #[test]
    fn as_lucene() {
        for (from, to) in [
            ("price < 5 and more", "price < 5 and more"),
            ("a &amp; b", "a &amp; b"),
            ("<p>one</p><p>two</p>", "\none\n\ntwo\n"),
            ("a<br>b<br/ >c", "a\nb\nc"),
            ("<b>bold</b>text", "boldtext"),
            ("x<script>var a='<b>';</script>y", "x\ny"),
            ("<script a='</script>'>b</script>c", "\nc"),
            ("<script><!-- </script> --></script>z", "\nz"),
            ("<script>a</scriptx>b</script>c", "\nc"),
            ("<b><script>x", ""),
            ("<!-- c > d -->k", "k"),
            ("<b>a</b> <!-- x", "a "),
            ("a <5 b> c", "a <5 b> c"),
            ("<a href=\"x>y\">l</a>", "l"),
            ("<p a=b'c>d'>e", "\nd'>e"),
            ("<a b='x>z", "z"),
            ("<b <i>x", "<b x"),
            ("<<b>>x", "<>x"),
            ("<a b=<c>d", "<a b=\nd"),
            ("</p x='1'>b", "</p x='1'>b"),
            ("< p >x</ p >", "\nx\n"),
            ("< / p>x", "< / p>x"),
            ("<![CDATA[ab<c>&amp;]]>d", "ab<c>&amp;d"),
            ("<b><![CDATA[a", "a"),
            ("<?xml version='1'?>q", "q"),
            ("<? php >x?>y", "<? php >x?>y"),
            ("<!DOCTYPE html><html>t", "\nt"),
            (
                "<b>&lt;&eacute;&nbsp;&#65;&#x42;&AMP;&unknown;&amp",
                "<\u{e9} AB&&unknown;&",
            ),
            ("<b>&amp&amp;", "&amp&"),
            ("<b>&#55357;&#xDE00;&#xDE00;", "\u{1f600}\u{fffd}"),
            ("<b>&#x110000;&#;&;", "&#x110000;&#;&;"),
        ] {
            assert_eq!(strip(from), to, "{from}");
        }
    }

    #[test]
    fn a_long_text_of_open_tags_takes_no_longer() {
        let t = std::time::Instant::now();
        for part in ["<a b='", "<a b=\"' <", "<a =' =\"", "<a ='<' ", "<!", "<?", "<script "] {
            let many = part.repeat(200_000);
            // (a text whose `>` is before all tags has none)
            assert!(strip(&format!(">{many}")).len() >= many.len() / 2, "{part}");
            let left = strip(&format!("{many}>x<script>y</script><p a='>'>z"));
            assert!(left.ends_with('z') && !left.contains("<script>"), "{part}");
        }
        assert!(t.elapsed().as_secs() < 20);
    }
}
