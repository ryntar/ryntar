//! Lucene's own stemmers of the language analyzers that are not Snowball ones, ported as they are (the
//! "light" stemmers of Jacques Savoy and the others named per function). Each works on a lowercased word.

fn ends(s: &[char], len: usize, suffix: &str) -> bool {
    let n = suffix.chars().count();
    len >= n && s[len - n..len].iter().copied().eq(suffix.chars())
}

fn out(s: &[char], len: usize) -> String {
    s[..len].iter().collect()
}

/// Lucene's `ElisionFilter`: an article and its apostrophe in front of a word are dropped.
pub fn elide(w: &str, articles: &std::collections::HashSet<String>) -> String {
    if let Some(i) = w.find(['\'', '\u{2019}']) {
        if articles.contains(&w[..i].to_lowercase()) {
            return w[i + w[i..].chars().next().map_or(1, char::len_utf8)..].to_string();
        }
    }
    w.to_string()
}

/// `FrenchLightStemmer`.
pub fn french_light(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let mut len = s.len();
    if len > 5 && s[len - 1] == 'x' {
        if s[len - 3] == 'a' && s[len - 2] == 'u' && s[len - 4] != 'e' {
            s[len - 2] = 'l';
        }
        len -= 1;
    }
    if len > 3 && s[len - 1] == 'x' {
        len -= 1;
    }
    if len > 3 && s[len - 1] == 's' {
        len -= 1;
    }
    if len > 9 && ends(&s, len, "issement") {
        len -= 6;
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 8 && ends(&s, len, "issant") {
        len -= 4;
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 6 && ends(&s, len, "ement") {
        len -= 4;
        if len > 3 && ends(&s, len, "ive") {
            len -= 1;
            s[len - 1] = 'f';
        }
        return french_norm(s, len);
    }
    if len > 11 && ends(&s, len, "ficatrice") {
        len -= 5;
        s[len - 2] = 'e';
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 10 && ends(&s, len, "ficateur") {
        len -= 4;
        s[len - 2] = 'e';
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 9 && ends(&s, len, "catrice") {
        len -= 3;
        s[len - 4] = 'q';
        s[len - 3] = 'u';
        s[len - 2] = 'e';
        return french_norm(s, len);
    }
    if len > 8 && ends(&s, len, "cateur") {
        len -= 2;
        s[len - 4] = 'q';
        s[len - 3] = 'u';
        s[len - 2] = 'e';
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 8 && ends(&s, len, "atrice") {
        len -= 4;
        s[len - 2] = 'e';
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 7 && ends(&s, len, "ateur") {
        len -= 3;
        s[len - 2] = 'e';
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 6 && ends(&s, len, "trice") {
        len -= 1;
        s[len - 3] = 'e';
        s[len - 2] = 'u';
        s[len - 1] = 'r';
    }
    if len > 5 && ends(&s, len, "ième") {
        return french_norm(s, len - 4);
    }
    if len > 7 && ends(&s, len, "teuse") {
        len -= 2;
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 6 && ends(&s, len, "teur") {
        len -= 1;
        s[len - 1] = 'r';
        return french_norm(s, len);
    }
    if len > 5 && ends(&s, len, "euse") {
        return french_norm(s, len - 2);
    }
    if len > 8 && ends(&s, len, "ère") {
        len -= 1;
        s[len - 2] = 'e';
        return french_norm(s, len);
    }
    if len > 7 && ends(&s, len, "ive") {
        len -= 1;
        s[len - 1] = 'f';
        return french_norm(s, len);
    }
    if len > 4 && (ends(&s, len, "folle") || ends(&s, len, "molle")) {
        len -= 2;
        s[len - 1] = 'u';
        return french_norm(s, len);
    }
    if len > 9 && ends(&s, len, "nnelle") {
        return french_norm(s, len - 5);
    }
    if len > 9 && ends(&s, len, "nnel") {
        return french_norm(s, len - 3);
    }
    if len > 4 && ends(&s, len, "ète") {
        len -= 1;
        s[len - 2] = 'e';
    }
    if len > 8 && ends(&s, len, "ique") {
        len -= 4;
    }
    if len > 8 && ends(&s, len, "esse") {
        return french_norm(s, len - 3);
    }
    if len > 7 && ends(&s, len, "inage") {
        return french_norm(s, len - 3);
    }
    if len > 9 && ends(&s, len, "isation") {
        len -= 7;
        if len > 5 && ends(&s, len, "ual") {
            s[len - 2] = 'e';
        }
        return french_norm(s, len);
    }
    if len > 9 && ends(&s, len, "isateur") {
        return french_norm(s, len - 7);
    }
    if len > 8 && ends(&s, len, "ation") {
        return french_norm(s, len - 5);
    }
    if len > 8 && ends(&s, len, "ition") {
        return french_norm(s, len - 5);
    }
    french_norm(s, len)
}

fn french_norm(mut s: Vec<char>, mut len: usize) -> String {
    if len > 4 {
        for c in s.iter_mut().take(len) {
            *c = match *c {
                'à' | 'á' | 'â' => 'a',
                'ô' => 'o',
                'è' | 'é' | 'ê' => 'e',
                'ù' | 'û' => 'u',
                'î' => 'i',
                'ç' => 'c',
                c => c,
            };
        }
        let mut ch = s[0];
        let mut i = 1;
        while i < len {
            if s[i] == ch && ch.is_alphabetic() {
                s.remove(i);
                len -= 1;
            } else {
                ch = s[i];
                i += 1;
            }
        }
    }
    if len > 4 && ends(&s, len, "ie") {
        len -= 2;
    }
    if len > 4 {
        if s[len - 1] == 'r' {
            len -= 1;
        }
        if s[len - 1] == 'e' {
            len -= 1;
        }
        if s[len - 1] == 'e' {
            len -= 1;
        }
        if s[len - 1] == s[len - 2] && s[len - 1].is_alphabetic() {
            len -= 1;
        }
    }
    out(&s, len)
}

/// `ItalianLightStemmer`.
pub fn italian_light(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let len = s.len();
    if len < 6 {
        return w.to_string();
    }
    for c in s.iter_mut() {
        *c = match *c {
            'à' | 'á' | 'â' | 'ä' => 'a',
            'ò' | 'ó' | 'ô' | 'ö' => 'o',
            'è' | 'é' | 'ê' | 'ë' => 'e',
            'ù' | 'ú' | 'û' | 'ü' => 'u',
            'ì' | 'í' | 'î' | 'ï' => 'i',
            c => c,
        };
    }
    let cut = match s[len - 1] {
        'e' if s[len - 2] == 'i' || s[len - 2] == 'h' => 2,
        'i' if s[len - 2] == 'h' || s[len - 2] == 'i' => 2,
        'a' | 'o' if s[len - 2] == 'i' => 2,
        'e' | 'i' | 'a' | 'o' => 1,
        _ => 0,
    };
    out(&s, len - cut)
}

/// `PortugueseLightStemmer`.
pub fn portuguese_light(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let mut len = s.len();
    if len < 4 {
        return w.to_string();
    }
    len = pt_remove_suffix(&mut s, len);
    if len > 3 && s[len - 1] == 'a' {
        len = pt_norm_feminine(&mut s, len);
    }
    if len > 4 && matches!(s[len - 1], 'e' | 'a' | 'o') {
        len -= 1;
    }
    for c in s.iter_mut().take(len) {
        *c = match *c {
            'à' | 'á' | 'â' | 'ä' | 'ã' => 'a',
            'ò' | 'ó' | 'ô' | 'ö' | 'õ' => 'o',
            'è' | 'é' | 'ê' | 'ë' => 'e',
            'ù' | 'ú' | 'û' | 'ü' => 'u',
            'ì' | 'í' | 'î' | 'ï' => 'i',
            'ç' => 'c',
            c => c,
        };
    }
    out(&s, len)
}

fn pt_remove_suffix(s: &mut [char], len: usize) -> usize {
    if len > 4 && ends(s, len, "es") && matches!(s[len - 3], 'r' | 's' | 'l' | 'z') {
        return len - 2;
    }
    if len > 3 && ends(s, len, "ns") {
        s[len - 2] = 'm';
        return len - 1;
    }
    if len > 4 && (ends(s, len, "eis") || ends(s, len, "éis")) {
        s[len - 3] = 'e';
        s[len - 2] = 'l';
        return len - 1;
    }
    if len > 4 && ends(s, len, "ais") {
        s[len - 2] = 'l';
        return len - 1;
    }
    if len > 4 && ends(s, len, "óis") {
        s[len - 3] = 'o';
        s[len - 2] = 'l';
        return len - 1;
    }
    if len > 4 && ends(s, len, "is") {
        s[len - 1] = 'l';
        return len;
    }
    if len > 3 && (ends(s, len, "ões") || ends(s, len, "ães")) {
        let len = len - 1;
        s[len - 2] = 'ã';
        s[len - 1] = 'o';
        return len;
    }
    if len > 6 && ends(s, len, "mente") {
        return len - 5;
    }
    if len > 3 && s[len - 1] == 's' {
        return len - 1;
    }
    len
}

fn pt_norm_feminine(s: &mut [char], len: usize) -> usize {
    if len > 7 && (ends(s, len, "inha") || ends(s, len, "iaca") || ends(s, len, "eira")) {
        s[len - 1] = 'o';
        return len;
    }
    if len > 6 {
        if ["osa", "ica", "ida", "ada", "iva", "ama"]
            .iter()
            .any(|x| ends(s, len, x))
        {
            s[len - 1] = 'o';
            return len;
        }
        if ends(s, len, "ona") {
            s[len - 3] = 'ã';
            s[len - 2] = 'o';
            return len - 1;
        }
        if ends(s, len, "ora") {
            return len - 1;
        }
        if ends(s, len, "esa") {
            s[len - 3] = 'ê';
            return len - 1;
        }
        if ends(s, len, "na") {
            s[len - 1] = 'o';
            return len;
        }
    }
    len
}

#[cfg(test)]
mod tests {
    #[test]
    fn light_stemmers() {
        assert_eq!(super::italian_light("biciclette"), "biciclett");
        assert_eq!(super::portuguese_light("nacionalidades"), "nacionalidad");
        assert_eq!(super::french_light("chevaux"), "cheval");
    }
}
