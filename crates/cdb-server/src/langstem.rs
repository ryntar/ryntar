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

/// `BulgarianStemmer`.
pub fn bulgarian(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let mut len = s.len();
    if len < 4 {
        return w.to_string();
    }
    if len > 5 && ends(&s, len, "ища") {
        return out(&s, len - 3);
    }
    len = bg_article(&s, len);
    len = bg_plural(&mut s, len);
    if len > 3 {
        if ends(&s, len, "я") {
            len -= 1;
        }
        if ends(&s, len, "а") || ends(&s, len, "о") || ends(&s, len, "е") {
            len -= 1;
        }
    }
    if len > 4 && ends(&s, len, "ен") {
        s[len - 2] = 'н';
        len -= 1;
    }
    if len > 5 && s[len - 2] == 'ъ' {
        s[len - 2] = s[len - 1];
        len -= 1;
    }
    out(&s, len)
}

fn bg_article(s: &[char], len: usize) -> usize {
    if len > 6 && ends(s, len, "ият") {
        return len - 3;
    }
    if len > 5 && ["ът", "то", "те", "та", "ия"].iter().any(|x| ends(s, len, x)) {
        return len - 2;
    }
    if len > 4 && ends(s, len, "ят") {
        return len - 2;
    }
    len
}

fn bg_plural(s: &mut [char], len: usize) -> usize {
    if len > 6 {
        if ends(s, len, "овци") {
            return len - 3;
        }
        if ends(s, len, "ове") {
            return len - 3;
        }
        if ends(s, len, "еве") {
            s[len - 3] = 'й';
            return len - 2;
        }
    }
    if len > 5 {
        if ends(s, len, "ища") {
            return len - 3;
        }
        if ends(s, len, "та") {
            return len - 2;
        }
        if ends(s, len, "ци") {
            s[len - 2] = 'к';
            return len - 1;
        }
        if ends(s, len, "зи") {
            s[len - 2] = 'г';
            return len - 1;
        }
        if s[len - 3] == 'е' && s[len - 1] == 'и' {
            s[len - 3] = 'я';
            return len - 1;
        }
    }
    if len > 4 {
        if ends(s, len, "си") {
            s[len - 2] = 'х';
            return len - 1;
        }
        if ends(s, len, "и") {
            return len - 1;
        }
    }
    len
}

/// `CzechStemmer`.
pub fn czech(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let mut len = cz_case(&s, s.len());
    if len > 5 && (ends(&s, len, "ov") || ends(&s, len, "in") || ends(&s, len, "ův")) {
        len -= 2;
    }
    if len > 0 {
        len = cz_norm(&mut s, len);
    }
    out(&s, len)
}

fn cz_case(s: &[char], len: usize) -> usize {
    if len > 7 && ends(s, len, "atech") {
        return len - 5;
    }
    if len > 6 && ["ětem", "etem", "atům"].iter().any(|x| ends(s, len, x)) {
        return len - 4;
    }
    const THREE: [&str; 25] = [
        "ech", "ich", "ích", "ého", "ěmi", "emi", "ému", "ěte", "ete", "ěti", "eti", "ího", "iho", "ími", "ímu", "imu",
        "ách", "ata", "aty", "ých", "ama", "ami", "ové", "ovi", "ými",
    ];
    if len > 5 && THREE.iter().any(|x| ends(s, len, x)) {
        return len - 3;
    }
    const TWO: [&str; 12] = ["em", "es", "ém", "ím", "ům", "at", "ám", "os", "us", "ým", "mi", "ou"];
    if len > 4 && TWO.iter().any(|x| ends(s, len, x)) {
        return len - 2;
    }
    if len > 3
        && matches!(
            s[len - 1],
            'a' | 'e' | 'i' | 'o' | 'u' | 'ů' | 'y' | 'á' | 'é' | 'í' | 'ý' | 'ě'
        )
    {
        return len - 1;
    }
    len
}

fn cz_norm(s: &mut [char], len: usize) -> usize {
    if ends(s, len, "čt") {
        s[len - 2] = 'c';
        s[len - 1] = 'k';
        return len;
    }
    if ends(s, len, "št") {
        s[len - 2] = 's';
        s[len - 1] = 'k';
        return len;
    }
    match s[len - 1] {
        'c' | 'č' => {
            s[len - 1] = 'k';
            return len;
        }
        'z' | 'ž' => {
            s[len - 1] = 'h';
            return len;
        }
        _ => {}
    }
    if len > 1 && s[len - 2] == 'e' {
        s[len - 2] = s[len - 1];
        return len - 1;
    }
    if len > 2 && s[len - 2] == 'ů' {
        s[len - 2] = 'o';
    }
    len
}

/// `LatvianStemmer`.
pub fn latvian(w: &str) -> String {
    const AFFIXES: [(&str, usize, bool); 38] = [
        ("ajiem", 3, false),
        ("ajai", 3, false),
        ("ajam", 2, false),
        ("ajām", 2, false),
        ("ajos", 2, false),
        ("ajās", 2, false),
        ("iem", 2, true),
        ("ajā", 2, false),
        ("ais", 2, false),
        ("ai", 2, false),
        ("ei", 2, false),
        ("ām", 1, false),
        ("am", 1, false),
        ("ēm", 1, false),
        ("īm", 1, false),
        ("im", 1, false),
        ("um", 1, false),
        ("us", 1, true),
        ("as", 1, false),
        ("ās", 1, false),
        ("es", 1, false),
        ("os", 1, true),
        ("ij", 1, false),
        ("īs", 1, false),
        ("ēs", 1, false),
        ("is", 1, false),
        ("ie", 1, false),
        ("u", 1, true),
        ("a", 1, true),
        ("i", 1, true),
        ("e", 1, false),
        ("ā", 1, false),
        ("ē", 1, false),
        ("ī", 1, false),
        ("ū", 1, false),
        ("o", 1, false),
        ("s", 0, false),
        ("š", 0, false),
    ];
    let mut s: Vec<char> = w.chars().collect();
    s.push('\0');
    let len = s.len() - 1;
    let vowels = s[..len]
        .iter()
        .filter(|c| matches!(c, 'a' | 'e' | 'i' | 'o' | 'u' | 'ā' | 'ī' | 'ē' | 'ū'))
        .count();
    for (affix, vc, palatal) in AFFIXES {
        let n = affix.chars().count();
        if vowels > vc && len >= n + 3 && ends(&s, len, affix) {
            let len = len - n;
            let len = if palatal { lv_unpalatalize(&mut s, len) } else { len };
            return out(&s, len);
        }
    }
    w.to_string()
}

fn lv_unpalatalize(s: &mut [char], mut len: usize) -> usize {
    if s[len] == 'u' {
        if ends(s, len, "kš") {
            len += 1;
            s[len - 2] = 's';
            s[len - 1] = 't';
            return len;
        }
        if ends(s, len, "ņņ") {
            s[len - 2] = 'n';
            s[len - 1] = 'n';
            return len;
        }
    }
    if ["pj", "bj", "mj", "vj"].iter().any(|x| ends(s, len, x)) {
        return len - 1;
    }
    let pairs = [
        ("šņ", 's', 'n'),
        ("žņ", 'z', 'n'),
        ("šļ", 's', 'l'),
        ("žļ", 'z', 'l'),
        ("ļņ", 'l', 'n'),
        ("ļļ", 'l', 'l'),
    ];
    for (p, a, b) in pairs {
        if ends(s, len, p) {
            s[len - 2] = a;
            s[len - 1] = b;
            return len;
        }
    }
    match s[len - 1] {
        'č' => s[len - 1] = 'c',
        'ļ' => s[len - 1] = 'l',
        'ņ' => s[len - 1] = 'n',
        _ => {}
    }
    len
}

/// `IndonesianStemmer` (with derivational stemming, as the analyzer has it).
pub fn indonesian(w: &str) -> String {
    let mut st = IdStem {
        s: w.chars().collect(),
        syl: 0,
        flags: 0,
    };
    st.syl = st.s.iter().filter(|c| matches!(c, 'a' | 'e' | 'i' | 'o' | 'u')).count();
    if st.syl > 2 {
        st.particle();
    }
    if st.syl > 2 {
        st.possessive();
    }
    let old = st.s.len();
    if st.syl > 2 {
        st.first_prefix();
    }
    if old != st.s.len() {
        let old = st.s.len();
        if st.syl > 2 {
            st.suffix();
        }
        if old != st.s.len() && st.syl > 2 {
            st.second_prefix();
        }
    } else {
        if st.syl > 2 {
            st.second_prefix();
        }
        if st.syl > 2 {
            st.suffix();
        }
    }
    st.s.iter().collect()
}

const ID_MENG: u32 = 1;
const ID_KE: u32 = 2;
const ID_PENG: u32 = 4;
const ID_DI: u32 = 8;
const ID_TER: u32 = 16;
const ID_BER: u32 = 32;
const ID_PE: u32 = 64;

struct IdStem {
    s: Vec<char>,
    syl: usize,
    flags: u32,
}

impl IdStem {
    fn ends(&self, x: &str) -> bool {
        ends(&self.s, self.s.len(), x)
    }
    fn starts(&self, x: &str) -> bool {
        let n = x.chars().count();
        self.s.len() >= n && self.s[..n].iter().copied().eq(x.chars())
    }
    fn vowel_at(&self, i: usize) -> bool {
        self.s.get(i).is_some_and(|c| matches!(c, 'a' | 'e' | 'i' | 'o' | 'u'))
    }
    fn cut(&mut self, n: usize) {
        self.s.truncate(self.s.len() - n);
        self.syl -= 1;
    }
    fn drop(&mut self, n: usize, flag: u32) {
        self.s.drain(..n);
        self.flags |= flag;
        self.syl -= 1;
    }
    fn particle(&mut self) {
        if self.ends("kah") || self.ends("lah") || self.ends("pun") {
            self.cut(3);
        }
    }
    fn possessive(&mut self) {
        if self.ends("ku") || self.ends("mu") {
            self.cut(2);
        } else if self.ends("nya") {
            self.cut(3);
        }
    }
    fn first_prefix(&mut self) {
        if self.starts("meng") {
            self.drop(4, ID_MENG);
        } else if self.starts("meny") && self.s.len() > 4 && self.vowel_at(4) {
            self.s[3] = 's';
            self.drop(3, ID_MENG);
        } else if self.starts("men") || self.starts("mem") {
            self.drop(3, ID_MENG);
        } else if self.starts("me") {
            self.drop(2, ID_MENG);
        } else if self.starts("peng") {
            self.drop(4, ID_PENG);
        } else if self.starts("peny") && self.s.len() > 4 && self.vowel_at(4) {
            self.s[3] = 's';
            self.drop(3, ID_PENG);
        } else if self.starts("peny") {
            self.drop(4, ID_PENG);
        } else if self.starts("pen") && self.s.len() > 3 && self.vowel_at(3) {
            self.s[2] = 't';
            self.drop(2, ID_PENG);
        } else if self.starts("pen") || self.starts("pem") {
            self.drop(3, ID_PENG);
        } else if self.starts("di") {
            self.drop(2, ID_DI);
        } else if self.starts("ter") {
            self.drop(3, ID_TER);
        } else if self.starts("ke") {
            self.drop(2, ID_KE);
        }
    }
    fn second_prefix(&mut self) {
        let len = self.s.len();
        if self.starts("ber") || (len == 7 && self.starts("belajar")) {
            self.drop(3, ID_BER);
        } else if self.starts("be") && len > 4 && !self.vowel_at(2) && self.s[3] == 'e' && self.s[4] == 'r' {
            self.drop(2, ID_BER);
        } else if self.starts("per") || (len == 7 && self.starts("pelajar")) {
            self.drop(3, 0);
        } else if self.starts("pe") {
            self.drop(2, ID_PE);
        }
    }
    fn suffix(&mut self) {
        let f = self.flags;
        if self.ends("kan") && f & (ID_KE | ID_PENG | ID_PE) == 0 {
            self.cut(3);
        } else if self.ends("an") && f & (ID_DI | ID_MENG | ID_TER) == 0 {
            self.cut(2);
        } else if self.ends("i") && !self.ends("si") && f & (ID_BER | ID_KE | ID_PENG) == 0 {
            self.cut(1);
        }
    }
}

/// A step of an RSLP stemmer (Lucene's `RSLPStemmerBase`).
struct RslpStep {
    min: usize,
    suffixes: Vec<Vec<char>>,
    rules: Vec<RslpRule>,
}

struct RslpRule {
    suffix: Vec<char>,
    min: usize,
    replacement: Vec<char>,
    /// exceptions: whole words (`whole`) or word endings
    exceptions: Vec<Vec<char>>,
    whole: bool,
}

fn ends_with(s: &[char], len: usize, x: &[char]) -> bool {
    len >= x.len() && &s[len - x.len()..len] == x
}

impl RslpStep {
    fn apply(&self, s: &mut Vec<char>, len: usize) -> usize {
        if len < self.min {
            return len;
        }
        if !self.suffixes.is_empty() && !self.suffixes.iter().any(|x| ends_with(s, len, x)) {
            return len;
        }
        for r in &self.rules {
            if len < r.suffix.len() + r.min || !ends_with(s, len, &r.suffix) {
                continue;
            }
            let excepted = if r.whole {
                r.exceptions.iter().any(|e| e[..] == s[..len])
            } else {
                r.exceptions.iter().any(|e| ends_with(s, len, e))
            };
            if excepted {
                continue;
            }
            let end = len - r.suffix.len();
            s.truncate(end);
            s.extend_from_slice(&r.replacement);
            return end + r.replacement.len();
        }
        len
    }
}

fn rslp_steps(data: &str) -> std::collections::HashMap<String, RslpStep> {
    let chars = |x: &str| -> Vec<Vec<char>> {
        x.split(',')
            .filter(|y| !y.is_empty())
            .map(|y| y.chars().collect())
            .collect()
    };
    let mut steps = std::collections::HashMap::new();
    let mut current: Option<(String, RslpStep, bool)> = None;
    for line in data.lines().filter(|l| !l.starts_with('#')) {
        let f: Vec<&str> = line.split('\t').collect();
        match f[0] {
            "S" => {
                if let Some((n, st, _)) = current.take() {
                    steps.insert(n, st);
                }
                let step = RslpStep {
                    min: f[2].parse().unwrap_or(0),
                    suffixes: chars(f[4]),
                    rules: Vec::new(),
                };
                current = Some((f[1].to_string(), step, f[3] == "1"));
            }
            "R" => {
                if let Some((_, st, set)) = current.as_mut() {
                    st.rules.push(RslpRule {
                        suffix: f[1].chars().collect(),
                        min: f[2].parse().unwrap_or(0),
                        replacement: f[3].chars().collect(),
                        exceptions: chars(f[4]),
                        whole: *set,
                    });
                }
            }
            _ => {}
        }
    }
    if let Some((n, st, _)) = current {
        steps.insert(n, st);
    }
    steps
}

/// `GalicianStemmer` (RSLP-based).
pub fn galician(w: &str) -> String {
    static STEPS: std::sync::OnceLock<std::collections::HashMap<String, RslpStep>> = std::sync::OnceLock::new();
    let steps = STEPS.get_or_init(|| rslp_steps(include_str!("../data/rslp/galician.tsv")));
    let mut s: Vec<char> = w.chars().collect();
    let mut len = s.len();
    if len == 0 {
        return String::new();
    }
    let step = |name: &str, s: &mut Vec<char>, len: usize| steps.get(name).map_or(len, |st| st.apply(s, len));
    len = step("Plural", &mut s, len);
    len = step("Unification", &mut s, len);
    len = step("Adverb", &mut s, len);
    loop {
        let old = len;
        len = step("Augmentative", &mut s, len);
        if len == old {
            break;
        }
    }
    let old = len;
    len = step("Noun", &mut s, len);
    if len == old {
        len = step("Verb", &mut s, len);
    }
    len = step("Vowel", &mut s, len);
    s[..len]
        .iter()
        .map(|c| match c {
            'á' => 'a',
            'é' | 'ê' => 'e',
            'í' => 'i',
            'ó' => 'o',
            'ú' => 'u',
            c => *c,
        })
        .collect()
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
