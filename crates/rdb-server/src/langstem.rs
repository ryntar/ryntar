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
        let mut kept = 1;
        for i in 1..len {
            if s[i] != ch || !ch.is_alphabetic() {
                ch = s[i];
                s[kept] = ch;
                kept += 1;
            }
        }
        len = kept;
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
    static STEPS: rdb_common::sync::OnceLock<std::collections::HashMap<String, RslpStep>> =
        rdb_common::sync::OnceLock::new();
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

/// `SoraniNormalizer`.
pub fn sorani_norm(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let mut i = 0;
    while i < s.len() {
        let last = i + 1 == s.len();
        match s[i] {
            '\u{64a}' | '\u{649}' => s[i] = '\u{6cc}',
            '\u{643}' => s[i] = '\u{6a9}',
            '\u{200c}' => {
                if i > 0 && s[i - 1] == '\u{647}' {
                    s[i - 1] = '\u{6d5}';
                }
                s.remove(i);
                continue;
            }
            '\u{647}' if last => s[i] = '\u{6d5}',
            '\u{629}' => s[i] = '\u{6d5}',
            '\u{6be}' => s[i] = '\u{647}',
            '\u{631}' if i == 0 => s[i] = '\u{695}',
            '\u{692}' => s[i] = '\u{695}',
            '\u{640}' | '\u{64b}'..='\u{652}' => {
                s.remove(i);
                continue;
            }
            c if is_format(c) => {
                s.remove(i);
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    s.into_iter().collect()
}

/// Java's `Character.getType(c) == FORMAT` (general category Cf).
fn is_format(c: char) -> bool {
    use icu_properties::props::GeneralCategory;
    icu_properties::CodePointMapData::<GeneralCategory>::new().get(c) == GeneralCategory::Format
}

/// `SoraniStemmer`.
pub fn sorani(w: &str) -> String {
    let s: Vec<char> = w.chars().collect();
    let mut len = s.len();
    let e = |len: usize, x: &str| ends(&s, len, x);
    if len > 5 && e(len, "دا") {
        len -= 2;
    } else if len > 4 && e(len, "نا") {
        len -= 1;
    } else if len > 6 && e(len, "ەوە") {
        len -= 3;
    }
    if len > 6 && (e(len, "مان") || e(len, "یان") || e(len, "تان")) {
        len -= 3;
    }
    const RULES: [(usize, &str, usize); 18] = [
        (6, "ێکی", 3),
        (7, "یەکی", 4),
        (5, "ێک", 2),
        (6, "یەک", 3),
        (6, "ەکە", 3),
        (5, "کە", 2),
        (7, "ەکان", 4),
        (6, "کان", 3),
        (7, "یانی", 4),
        (6, "انی", 3),
        (6, "یان", 3),
        (5, "ان", 2),
        (7, "یانە", 4),
        (6, "انە", 3),
        (5, "ایە", 2),
        (5, "ەیە", 2),
        (4, "ە", 1),
        (4, "ی", 1),
    ];
    let cut = RULES.iter().find(|(m, x, _)| len > *m && e(len, x)).map_or(0, |r| r.2);
    out(&s, len - cut)
}

/// `PersianNormalizer`.
pub fn persian_norm(w: &str) -> String {
    w.chars()
        .filter(|c| *c != '\u{654}')
        .map(|c| match c {
            '\u{6cc}' | '\u{6d2}' => '\u{64a}',
            '\u{6a9}' => '\u{643}',
            '\u{6c0}' | '\u{6c1}' => '\u{647}',
            c => c,
        })
        .collect()
}

/// `PersianStemmer`: every suffix in turn, each removed when at least two characters stay.
pub fn persian(w: &str) -> String {
    let s: Vec<char> = w.chars().collect();
    let mut len = s.len();
    for x in ["ات", "ان", "ترين", "تر", "يي", "ي", "ها", "\u{200c}"] {
        let n = x.chars().count();
        if len >= n + 2 && ends(&s, len, x) {
            len -= n;
        }
    }
    out(&s, len)
}

/// `BengaliNormalizer`.
pub fn bengali_norm(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let mut i: isize = 0;
    while (i as usize) < s.len() {
        let u = i as usize;
        let len = s.len();
        match s[u] {
            '\u{981}' => {
                s.remove(u);
                i -= 1;
            }
            '\u{9c0}' => s[u] = '\u{9bf}',
            '\u{9c2}' => s[u] = '\u{9c1}',
            '\u{995}' => {
                if u + 2 < len && s[u + 1] == '\u{9cd}' && s[u + 2] == '\u{9bf}' {
                    if u == 0 {
                        s[u] = '\u{996}';
                        s.remove(u + 2);
                        s.remove(u + 1);
                    } else {
                        s[u + 1] = '\u{996}';
                        s.remove(u + 2);
                    }
                }
            }
            '\u{999}' => s[u] = '\u{982}',
            '\u{9af}' => {
                if u == 2 && s[u - 1] == '\u{9cd}' {
                    s[u - 1] = '\u{9c7}';
                    if u + 1 < len && s[u + 1] == '\u{9be}' {
                        s.remove(u + 1);
                    }
                    s.remove(u);
                    i -= 1;
                } else if u >= 1 && s[u - 1] == '\u{9cd}' {
                    s.remove(u);
                    s.remove(u - 1);
                    i -= 2;
                }
            }
            '\u{9ac}' => {
                if !(u == 0 || s[u - 1] != '\u{9cd}') {
                    if u == 2 || (u >= 5 && s[u - 3] == '\u{9cd}') {
                        s.remove(u);
                        s.remove(u - 1);
                        i -= 2;
                    } else if u >= 2 {
                        s[u - 1] = s[u - 2];
                        s.remove(u);
                        i -= 1;
                    }
                }
            }
            '\u{983}' => {
                if u + 1 == len {
                    if len <= 3 {
                        s[u] = '\u{9b9}';
                    } else {
                        s.remove(u);
                    }
                } else {
                    s[u] = s[u + 1];
                }
            }
            '\u{9b6}' | '\u{9b7}' => s[u] = '\u{9b8}',
            '\u{9a3}' => s[u] = '\u{9a8}',
            '\u{9dc}' | '\u{9dd}' => s[u] = '\u{9b0}',
            '\u{9ce}' => s[u] = '\u{9a4}',
            _ => {}
        }
        i += 1;
    }
    s.into_iter().collect()
}

const BN_GROUPS: &[(usize, &[&str], usize)] = &[
    (
        9,
        &["িয়াছিলাম", "িতেছিলাম", "িতেছিলেন", "ইতেছিলেন", "িয়াছিলেন", "ইয়াছিলেন"],
        8,
    ),
    (
        8,
        &["িতেছিলি", "িতেছিলে", "িয়াছিলা", "িয়াছিলে", "িতেছিলা", "িয়াছিলি", "য়েদেরকে"],
        7,
    ),
    (
        7,
        &["িতেছিস", "িতেছেন", "িয়াছিস", "িয়াছেন", "েছিলাম", "েছিলেন", "েদেরকে"],
        6,
    ),
    (
        6,
        &[
            "িতেছি",
            "িতেছা",
            "িতেছে",
            "ছিলাম",
            "ছিলেন",
            "িয়াছি",
            "িয়াছা",
            "িয়াছে",
            "েছিলে",
            "েছিলা",
            "য়েদের",
            "দেরকে",
        ],
        5,
    ),
    (
        5,
        &[
            "িলাম",
            "িলেন",
            "িতাম",
            "িতেন",
            "িবেন",
            "ছিলি",
            "ছিলে",
            "ছিলা",
            "তেছে",
            "িতেছ",
            "খানা",
            "খানি",
            "গুলো",
            "গুলি",
            "য়েরা",
            "েদের",
        ],
        4,
    ),
    (
        4,
        &[
            "লাম",
            "িলি",
            "ইলি",
            "িলে",
            "ইলে",
            "লেন",
            "িলা",
            "ইলা",
            "তাম",
            "িতি",
            "ইতি",
            "িতে",
            "ইতে",
            "তেন",
            "িতা",
            "িবা",
            "ইবা",
            "িবি",
            "ইবি",
            "বেন",
            "িবে",
            "ইবে",
            "ছেন",
            "য়োন",
            "য়ের",
            "েরা",
            "দের",
        ],
        3,
    ),
    (
        3,
        &[
            "িস", "েন", "লি", "লে", "লা", "তি", "তে", "তা", "বি", "বে", "বা", "ছি", "ছা", "ছে", "ুন", "ুক", "টা", "টি", "নি",
            "ের", "তে", "রা", "কে",
        ],
        2,
    ),
    (2, &["ি", "ী", "া", "ো", "ে", "ব", "ত"], 1),
];

/// `BengaliStemmer`: the longest suffix group that fits, as Lucene orders them.
pub fn bengali(w: &str) -> String {
    let s: Vec<char> = w.chars().collect();
    let len = s.len();
    for (min, suffixes, cut) in BN_GROUPS {
        if len > *min && suffixes.iter().any(|x| ends(&s, len, x)) {
            return out(&s, len - cut);
        }
    }
    w.to_string()
}

/// Lucene's `IndicNormalizer`: decomposed (multi-part) forms of a letter become the composed one. The
/// table is Lucene's: offsets in the script block (ISCII layout), the third part (-1: none, 0xFF: ZWJ),
/// the composed offset, and the scripts it holds for.
const INDIC: [[i32; 5]; 72] = [
    [5, 62, 69, 17, 9],
    [5, 62, 70, 18, 1],
    [5, 62, 71, 19, 9],
    [5, 62, 72, 20, 9],
    [5, 62, -1, 6, 31],
    [5, 69, -1, 114, 1],
    [5, 69, -1, 13, 8],
    [5, 70, -1, 4, 1],
    [5, 71, -1, 15, 8],
    [5, 72, -1, 16, 12],
    [5, 73, -1, 17, 9],
    [5, 74, -1, 18, 1],
    [5, 75, -1, 19, 9],
    [5, 76, -1, 20, 13],
    [6, 69, -1, 17, 9],
    [6, 70, -1, 18, 1],
    [6, 71, -1, 19, 9],
    [6, 72, -1, 20, 9],
    [7, 87, -1, 8, 256],
    [9, 65, -1, 10, 1],
    [9, 87, -1, 10, 288],
    [14, 70, -1, 16, 256],
    [15, 69, -1, 13, 1],
    [15, 70, -1, 14, 1],
    [15, 71, -1, 16, 1],
    [15, 87, -1, 16, 16],
    [18, 62, -1, 19, 256],
    [18, 76, -1, 20, 192],
    [18, 85, -1, 19, 64],
    [18, 87, -1, 20, 288],
    [19, 87, -1, 20, 16],
    [21, 60, -1, 88, 1],
    [22, 60, -1, 89, 5],
    [23, 60, -1, 90, 5],
    [28, 60, -1, 91, 5],
    [33, 60, -1, 92, 19],
    [34, 60, -1, 93, 19],
    [35, 77, 255, 122, 256],
    [36, 77, 255, 78, 2],
    [40, 60, -1, 41, 1],
    [40, 77, 255, 123, 256],
    [43, 60, -1, 94, 5],
    [47, 60, -1, 95, 3],
    [44, 65, 65, 11, 64],
    [48, 60, -1, 49, 1],
    [48, 77, 255, 124, 256],
    [50, 77, 255, 125, 256],
    [51, 60, -1, 52, 1],
    [51, 77, 255, 126, 256],
    [53, 65, -1, 46, 64],
    [62, 69, -1, 73, 9],
    [62, 70, -1, 74, 1],
    [62, 71, -1, 75, 9],
    [62, 72, -1, 76, 9],
    [63, 85, -1, 64, 128],
    [65, 65, -1, 66, 4],
    [70, 62, -1, 74, 288],
    [70, 66, 85, 75, 128],
    [70, 66, -1, 74, 128],
    [70, 70, -1, 72, 256],
    [70, 85, -1, 71, 192],
    [70, 86, -1, 72, 192],
    [70, 87, -1, 76, 288],
    [71, 62, -1, 75, 306],
    [71, 87, -1, 76, 18],
    [74, 85, -1, 75, 128],
    [114, 63, -1, 7, 4],
    [114, 64, -1, 8, 4],
    [114, 71, -1, 15, 4],
    [115, 65, -1, 9, 4],
    [115, 66, -1, 10, 4],
    [115, 75, -1, 19, 4],
];

pub fn indic_norm(w: &str) -> String {
    // (block start, flag): Devanagari … Malayalam
    fn script(c: char) -> Option<(u32, i32)> {
        let c = c as u32;
        (0x0900..0x0D80).contains(&c).then(|| {
            let k = (c - 0x0900) / 0x80;
            (0x0900 + k * 0x80, 1 << k)
        })
    }
    let mut s: Vec<char> = w.chars().collect();
    let mut pos = 0;
    while pos < s.len() {
        if let Some((base, flag)) = script(s[pos]) {
            let ch0 = (s[pos] as u32 - base) as i32;
            if pos + 1 < s.len() && script(s[pos + 1]).map(|x| x.0) == Some(base) {
                let ch1 = (s[pos + 1] as u32 - base) as i32;
                let ch2 = match s.get(pos + 2) {
                    Some('\u{200d}') => 0xFF,
                    Some(c) if script(*c).map(|x| x.0) == Some(base) => (*c as u32 - base) as i32,
                    _ => -1,
                };
                if let Some(r) = INDIC
                    .iter()
                    .find(|r| r[0] == ch0 && r[4] & flag != 0 && r[1] == ch1 && (r[2] < 0 || r[2] == ch2))
                {
                    s[pos] = char::from_u32(base + r[3] as u32).unwrap_or(s[pos]);
                    s.remove(pos + 1);
                    if r[2] >= 0 {
                        s.remove(pos + 1);
                    }
                }
            }
        }
        pos += 1;
    }
    s.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every line of the table is a step or a rule that can be read, and the steps are those the stemmer takes.
    #[test]
    fn the_galician_table_is_whole() {
        let data = include_str!("../data/rslp/galician.tsv");
        for l in data.lines().filter(|l| !l.starts_with('#')) {
            let f: Vec<&str> = l.split('\t').collect();
            assert_eq!(f.len(), 5, "{l}");
            assert!(matches!(f[0], "S" | "R") && f[2].parse::<usize>().is_ok(), "{l}");
        }
        let steps = rslp_steps(data);
        let mut names: Vec<&str> = steps.keys().map(String::as_str).collect();
        names.sort_unstable();
        let all = [
            "Adverb",
            "Augmentative",
            "Noun",
            "Plural",
            "Unification",
            "Verb",
            "Vowel",
        ];
        assert_eq!(names, all);
        assert!(steps.values().all(|s| !s.rules.is_empty()));
        assert_eq!((galician("luces"), galician("casas")), ("luz".into(), "cas".into()));
    }

    #[test]
    fn light_stemmers() {
        assert_eq!(super::italian_light("biciclette"), "biciclett");
        assert_eq!(super::portuguese_light("nacionalidades"), "nacionalidad");
        assert_eq!(super::french_light("chevaux"), "cheval");
    }
}
