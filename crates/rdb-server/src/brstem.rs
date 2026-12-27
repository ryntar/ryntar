//! Brazilian Portuguese stemmer: a port of Lucene 10.5.2
//! `org.apache.lucene.analysis.br.BrazilianStemmer` (Apache License 2.0),
//! including the way `BrazilianStemFilter` applies it (a `null` result keeps
//! the original term). Lucene's quirks are kept on purpose: the regions R1,
//! R2 and RV are computed once and never refreshed, the `logias` rule does
//! not change the term, and the `ira` rule of step 2 removes `ava`.

use unicode_general_category::{get_general_category, GeneralCategory as Gc};

/// Stems a term exactly like Lucene's `BrazilianStemFilter`.
pub fn brazilian_stem(term: &str) -> String {
    match stem(term) {
        Some(s) => s.into_iter().collect(),
        None => term.to_string(),
    }
}

type Chars = Vec<char>;

/// Length in UTF-16 code units, as Java's `String.length()`.
fn jlen(s: &[char]) -> usize {
    s.iter().map(|c| c.len_utf16()).sum()
}

/// Java `Character.isLetter(char)` applied to one UTF-16 code unit.
fn is_letter(c: char) -> bool {
    (c as u32) < 0x10000
        && matches!(
            get_general_category(c),
            Gc::UppercaseLetter | Gc::LowercaseLetter | Gc::TitlecaseLetter | Gc::ModifierLetter | Gc::OtherLetter
        )
}

fn stem(term: &str) -> Option<Chars> {
    let mut ct = create_ct(term);
    let l = jlen(&ct);
    if !(3..30).contains(&l) {
        return None;
    }
    if !ct.iter().all(|&c| is_letter(c)) {
        return Some(ct);
    }
    let r1 = get_r1(Some(&ct));
    let r2 = get_r1(r1.as_deref());
    let rv = get_rv(&ct);
    let mut altered = step1(&mut ct, r1.as_deref(), r2.as_deref(), rv.as_deref());
    if !altered {
        altered = step2(&mut ct, rv.as_deref());
    }
    if altered {
        step3(&mut ct, rv.as_deref());
    } else {
        step4(&mut ct, rv.as_deref());
    }
    step5(&mut ct, rv.as_deref());
    Some(ct)
}

fn is_vowel(c: char) -> bool {
    matches!(c, 'a' | 'e' | 'i' | 'o' | 'u')
}

fn get_r1(value: Option<&[char]>) -> Option<Chars> {
    let value = value?;
    let i = value.len().saturating_sub(1);
    let mut j = 0;
    while j < i && !is_vowel(value[j]) {
        j += 1;
    }
    if j >= i {
        return None;
    }
    while j < i && is_vowel(value[j]) {
        j += 1;
    }
    if j >= i {
        return None;
    }
    Some(value[j + 1..].to_vec())
}

fn get_rv(value: &[char]) -> Option<Chars> {
    if value.is_empty() {
        return None;
    }
    let i = value.len() - 1;
    if i > 0 && !is_vowel(value[1]) {
        let mut j = 2;
        while j < i && !is_vowel(value[j]) {
            j += 1;
        }
        if j < i {
            return Some(value[j + 1..].to_vec());
        }
    }
    if i > 1 && is_vowel(value[0]) && is_vowel(value[1]) {
        let mut j = 2;
        while j < i && is_vowel(value[j]) {
            j += 1;
        }
        if j < i {
            return Some(value[j + 1..].to_vec());
        }
    }
    if i > 2 {
        return Some(value[3..].to_vec());
    }
    None
}

fn change_term(value: &str) -> Chars {
    value
        .to_lowercase()
        .chars()
        .map(|c| match c {
            'á' | 'â' | 'ã' => 'a',
            'é' | 'ê' => 'e',
            'í' => 'i',
            'ó' | 'ô' | 'õ' => 'o',
            'ú' | 'ü' => 'u',
            'ç' => 'c',
            'ñ' => 'n',
            c => c,
        })
        .collect()
}

fn create_ct(term: &str) -> Chars {
    let mut ct = change_term(term);
    if jlen(&ct) < 2 {
        return ct;
    }
    if matches!(ct[0], '"' | '\'' | '-' | ',' | ';' | '.' | '?' | '!') {
        ct.remove(0);
    }
    if jlen(&ct) < 2 {
        return ct;
    }
    if matches!(ct[ct.len() - 1], '-' | ',' | ';' | '.' | '?' | '!' | '\'' | '"') {
        ct.pop();
    }
    ct
}

fn suffix(value: Option<&[char]>, suf: &str) -> bool {
    match value {
        Some(v) => {
            let n = suf.chars().count();
            n <= v.len() && v[v.len() - n..].iter().copied().eq(suf.chars())
        }
        None => false,
    }
}

fn remove_suffix(ct: &mut Chars, suf: &str) {
    if suffix(Some(ct), suf) {
        let n = suf.chars().count();
        ct.truncate(ct.len() - n);
    }
}

fn replace_suffix(ct: &mut Chars, suf: &str, to: &str) {
    if suffix(Some(ct), suf) {
        remove_suffix(ct, suf);
        ct.extend(to.chars());
    }
}

fn suffix_preceded(value: Option<&[char]>, suf: &str, preceded: &str) -> bool {
    match value {
        Some(v) if suffix(Some(v), suf) => {
            let n = suf.chars().count();
            suffix(Some(&v[..v.len() - n]), preceded)
        }
        _ => false,
    }
}

/// What a step-1 rule does to CT when it matches.
enum Act {
    Remove,
    Replace(&'static str),
    /// Lucene computes the replacement and discards it.
    Keep,
}

/// Region a step-1 rule checks besides CT.
#[derive(Clone, Copy)]
enum Reg {
    R1,
    R2,
    /// RV, and the suffix must be preceded by `e` in CT.
    RvE,
}

fn step1(ct: &mut Chars, r1: Option<&[char]>, r2: Option<&[char]>, rv: Option<&[char]>) -> bool {
    use Act::*;
    use Reg::*;
    // (minimum CT length, suffix, region, action), in Lucene's order.
    const RULES: &[(usize, &str, Reg, Act)] = &[
        (0, "uciones", R2, Replace("u")),
        (6, "imentos", R2, Remove),
        (6, "amentos", R2, Remove),
        (6, "adores", R2, Remove),
        (6, "adoras", R2, Remove),
        (6, "logias", R2, Keep),
        (6, "encias", R2, Replace("ente")),
        (6, "amente", R1, Remove),
        (6, "idades", R2, Remove),
        (5, "acoes", R2, Remove),
        (5, "imento", R2, Remove),
        (5, "amento", R2, Remove),
        (5, "adora", R2, Remove),
        (5, "ismos", R2, Remove),
        (5, "istas", R2, Remove),
        (5, "logia", R2, Replace("log")),
        (5, "ucion", R2, Replace("u")),
        (5, "encia", R2, Replace("ente")),
        (5, "mente", R2, Remove),
        (5, "idade", R2, Remove),
        (4, "acao", R2, Remove),
        (4, "ezas", R2, Remove),
        (4, "icos", R2, Remove),
        (4, "icas", R2, Remove),
        (4, "ismo", R2, Remove),
        (4, "avel", R2, Remove),
        (4, "ivel", R2, Remove),
        (4, "ista", R2, Remove),
        (4, "osos", R2, Remove),
        (4, "osas", R2, Remove),
        (4, "ador", R2, Remove),
        (4, "ivas", R2, Remove),
        (4, "ivos", R2, Remove),
        (4, "iras", RvE, Replace("ir")),
        (3, "eza", R2, Remove),
        (3, "ico", R2, Remove),
        (3, "ica", R2, Remove),
        (3, "oso", R2, Remove),
        (3, "osa", R2, Remove),
        (3, "iva", R2, Remove),
        (3, "ivo", R2, Remove),
        (3, "ira", RvE, Replace("ir")),
    ];
    for (min, suf, reg, act) in RULES {
        if jlen(ct) < *min || !suffix(Some(ct), suf) {
            continue;
        }
        let ok = match reg {
            R1 => suffix(r1, suf),
            R2 => suffix(r2, suf),
            RvE => suffix(rv, suf) && suffix_preceded(Some(ct), suf, "e"),
        };
        if ok {
            match act {
                Remove => remove_suffix(ct, suf),
                Replace(to) => replace_suffix(ct, suf, to),
                Keep => {}
            }
            return true;
        }
    }
    false
}

fn step2(ct: &mut Chars, rv: Option<&[char]>) -> bool {
    let Some(rv) = rv else { return false };
    // (minimum RV length, suffix checked in RV, suffix removed from CT), in Lucene's order.
    const RULES: &[(usize, &str, &str)] = &[
        (7, "issemos", "issemos"),
        (7, "essemos", "essemos"),
        (7, "assemos", "assemos"),
        (7, "ariamos", "ariamos"),
        (7, "eriamos", "eriamos"),
        (7, "iriamos", "iriamos"),
        (6, "iremos", "iremos"),
        (6, "eremos", "eremos"),
        (6, "aremos", "aremos"),
        (6, "avamos", "avamos"),
        (6, "iramos", "iramos"),
        (6, "eramos", "eramos"),
        (6, "aramos", "aramos"),
        (6, "asseis", "asseis"),
        (6, "esseis", "esseis"),
        (6, "isseis", "isseis"),
        (6, "arieis", "arieis"),
        (6, "erieis", "erieis"),
        (6, "irieis", "irieis"),
        (5, "irmos", "irmos"),
        (5, "iamos", "iamos"),
        (5, "armos", "armos"),
        (5, "ermos", "ermos"),
        (5, "areis", "areis"),
        (5, "ereis", "ereis"),
        (5, "ireis", "ireis"),
        (5, "asses", "asses"),
        (5, "esses", "esses"),
        (5, "isses", "isses"),
        (5, "astes", "astes"),
        (5, "assem", "assem"),
        (5, "essem", "essem"),
        (5, "issem", "issem"),
        (5, "ardes", "ardes"),
        (5, "erdes", "erdes"),
        (5, "irdes", "irdes"),
        (5, "ariam", "ariam"),
        (5, "eriam", "eriam"),
        (5, "iriam", "iriam"),
        (5, "arias", "arias"),
        (5, "erias", "erias"),
        (5, "irias", "irias"),
        (5, "estes", "estes"),
        (5, "istes", "istes"),
        (5, "aveis", "aveis"),
        (4, "aria", "aria"),
        (4, "eria", "eria"),
        (4, "iria", "iria"),
        (4, "asse", "asse"),
        (4, "esse", "esse"),
        (4, "isse", "isse"),
        (4, "aste", "aste"),
        (4, "este", "este"),
        (4, "iste", "iste"),
        (4, "arei", "arei"),
        (4, "erei", "erei"),
        (4, "irei", "irei"),
        (4, "aram", "aram"),
        (4, "eram", "eram"),
        (4, "iram", "iram"),
        (4, "avam", "avam"),
        (4, "arem", "arem"),
        (4, "erem", "erem"),
        (4, "irem", "irem"),
        (4, "ando", "ando"),
        (4, "endo", "endo"),
        (4, "indo", "indo"),
        (4, "arao", "arao"),
        (4, "erao", "erao"),
        (4, "irao", "irao"),
        (4, "adas", "adas"),
        (4, "idas", "idas"),
        (4, "aras", "aras"),
        (4, "eras", "eras"),
        (4, "iras", "iras"),
        (4, "avas", "avas"),
        (4, "ares", "ares"),
        (4, "eres", "eres"),
        (4, "ires", "ires"),
        (4, "ados", "ados"),
        (4, "idos", "idos"),
        (4, "amos", "amos"),
        (4, "emos", "emos"),
        (4, "imos", "imos"),
        (4, "ieis", "ieis"),
        (3, "ada", "ada"),
        (3, "ida", "ida"),
        (3, "ara", "ara"),
        (3, "era", "era"),
        (3, "ira", "ava"),
        (3, "iam", "iam"),
        (3, "ado", "ado"),
        (3, "ido", "ido"),
        (3, "ias", "ias"),
        (3, "ais", "ais"),
        (3, "eis", "eis"),
        (3, "ear", "ear"),
        (2, "ia", "ia"),
        (2, "ei", "ei"),
        (2, "am", "am"),
        (2, "em", "em"),
        (2, "ar", "ar"),
        (2, "er", "er"),
        (2, "ir", "ir"),
        (2, "as", "as"),
        (2, "es", "es"),
        (2, "is", "is"),
        (2, "eu", "eu"),
        (2, "iu", "iu"),
        (2, "ou", "ou"),
    ];
    let rl = jlen(rv);
    for (min, suf, rem) in RULES {
        if rl >= *min && suffix(Some(rv), suf) {
            remove_suffix(ct, rem);
            return true;
        }
    }
    false
}

fn step3(ct: &mut Chars, rv: Option<&[char]>) {
    if suffix(rv, "i") && suffix_preceded(rv, "i", "c") {
        remove_suffix(ct, "i");
    }
}

fn step4(ct: &mut Chars, rv: Option<&[char]>) {
    for suf in ["os", "a", "i", "o"] {
        if suffix(rv, suf) {
            remove_suffix(ct, suf);
            return;
        }
    }
}

fn step5(ct: &mut Chars, rv: Option<&[char]>) {
    if suffix(rv, "e") {
        if suffix_preceded(rv, "e", "gu") {
            remove_suffix(ct, "e");
            remove_suffix(ct, "u");
        } else if suffix_preceded(rv, "e", "ci") {
            remove_suffix(ct, "e");
            remove_suffix(ct, "i");
        } else {
            remove_suffix(ct, "e");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Expected stems were produced by Elasticsearch 9.5.7 (Lucene 10.5.2).
    const CASES: &[(&str, &str)] = &[
        ("Ação", "aca"),
        ("ações", "aco"),
        ("ÁRVORE", "arvor"),
        ("coração", "coraca"),
        ("corações", "coraco"),
        ("informação", "inform"),
        ("informações", "inform"),
        ("nação", "naca"),
        ("nações", "naco"),
        ("português", "portugu"),
        ("portuguesa", "portugues"),
        ("brasileiro", "brasileir"),
        ("brasileiros", "brasileir"),
        ("brasileiras", "brasileir"),
        ("cidade", "cidad"),
        ("cidades", "cidad"),
        ("possível", "possivel"),
        ("possíveis", "possiv"),
        ("amável", "amavel"),
        ("rapidamente", "rapid"),
        ("ciência", "cienc"),
        ("ciências", "cienc"),
        ("paciência", "pacienc"),
        ("político", "polit"),
        ("políticos", "polit"),
        ("política", "polit"),
        ("políticas", "polit"),
        ("brincadeira", "brincadeir"),
        ("falássemos", "fal"),
        ("comêssemos", "com"),
        ("partíssemos", "part"),
        ("falaríamos", "fal"),
        ("comeríamos", "com"),
        ("partiríamos", "part"),
        ("falávamos", "fal"),
        ("faláramos", "fal"),
        ("comêramos", "com"),
        ("falásseis", "fal"),
        ("falaríeis", "fal"),
        ("comíamos", "com"),
        ("falarão", "fal"),
        ("comerão", "com"),
        ("partirão", "part"),
        ("cansadas", "cans"),
        ("faláveis", "fal"),
        ("dias", "dias"),
        ("jornais", "jorn"),
        ("papéis", "pap"),
        ("guerra", "guerr"),
        ("seguinte", "seguint"),
        ("pessoa", "pesso"),
        ("pessoas", "pesso"),
        ("táxi", "tax"),
        ("água", "agu"),
        ("antigo", "antig"),
        ("antigua", "antigu"),
        ("ônibus", "onibus"),
        ("açúcar", "acuc"),
        ("mãe", "mae"),
        ("pão", "pao"),
        ("irmão", "irma"),
        ("irmãos", "irma"),
        ("órgão", "orga"),
        ("bênção", "benca"),
        ("crianças", "crianc"),
        ("criança", "crianc"),
        ("espanhol", "espanhol"),
        ("espanhola", "espanhol"),
        ("oração", "oraca"),
        ("evolución", "evolu"),
        ("revolución", "revolu"),
        ("\"hello\"", "hell"),
        ("-abc-", "abc"),
        ("casa!", "cas"),
        ("'teste'", "test"),
        ("a1b2", "a1b2"),
        ("ab", "ab"),
        ("x", "x"),
        ("abcdefghijklmnopqrstuvwxyzabcdefg", "abcdefghijklmnopqrstuvwxyzabcdefg"),
        ("mês", "mes"),
        ("você", "voc"),
        ("vocês", "voc"),
        ("nós", "nos"),
        ("avó", "avo"),
        ("avô", "avo"),
        ("fácil", "facil"),
        ("difícil", "dificil"),
        ("útil", "util"),
        ("úteis", "ute"),
        ("bíblia", "bibl"),
        ("ônus", "onus"),
        ("pólen", "polen"),
        ("ímã", "ima"),
        ("Ñandu", "nandu"),
        ("MÜLLER", "mull"),
        ("straße", "straß"),
        ("ﬁnal", "ﬁnal"),
        ("rea", "rea"),
        ("desa", "des"),
        ("ina", "ina"),
        ("cona", "con"),
        ("aa", "aa"),
        ("ea", "ea"),
        ("oa", "oa"),
        ("ua", "ua"),
        ("reacao", "reaca"),
        ("desacao", "desaca"),
        ("inacao", "inaca"),
        ("conacao", "conaca"),
        ("aacao", "aaca"),
        ("sentiste", "sent"),
        ("imoiste", "imo"),
        ("icaam", "ica"),
        ("portuguasse", "portugu"),
        ("arieiicas", "arieiic"),
        ("iramoaras", "iramo"),
        ("ereiirieis", "erei"),
        ("iremoia", "iremo"),
        ("imenterias", "iment"),
        ("cidaria", "cid"),
        ("iramoerieis", "iramo"),
        ("comido", "com"),
        ("ereirias", "ere"),
        ("vendareis", "vend"),
        ("icoeram", "ico"),
        ("sentaramos", "sent"),
        ("jornalia", "jornal"),
        ("logiaarias", "logia"),
        ("ereuciones", "ereucion"),
        ("iamoerdes", "iamo"),
        ("icoareis", "ico"),
        ("eremoaste", "eremo"),
        ("astareis", "astar"),
        ("iriamoaveis", "iriamo"),
        ("solavas", "sol"),
        ("dormido", "dorm"),
        ("iriaeremos", "iria"),
        ("soles", "sol"),
        ("essemoismo", "essemo"),
        ("asseira", "asseir"),
        ("ucioneam", "ucione"),
        ("partadora", "partador"),
        ("isseiista", "isseiist"),
        ("conidas", "con"),
        ("conhecivas", "conhec"),
        ("revadores", "revador"),
        ("oarieis", "oar"),
        ("imoezas", "imoez"),
        ("estudicos", "estud"),
        ("adoreido", "adore"),
        ("oiram", "oir"),
        ("bebasseis", "beb"),
        ("desucione", "desucion"),
        ("acaaria", "aca"),
        ("ereieste", "erei"),
        ("indavamos", "indav"),
        ("logiaeu", "logia"),
        ("asseariam", "asse"),
        ("logiias", "logi"),
        ("desivas", "desiv"),
        ("emoasse", "emo"),
        ("assemoirdes", "assemo"),
        ("osaereis", "osa"),
        ("asol", "asol"),
        ("ieiindo", "ieiind"),
        ("endismos", "endism"),
        ("portuguou", "portugu"),
        ("ariamoirao", "ariamo"),
        ("famicas", "famic"),
        ("amarieis", "amar"),
        ("brasilem", "brasil"),
        ("erieiadas", "eriei"),
        ("meninido", "menin"),
        ("perdivas", "perdiv"),
        ("isseiou", "issei"),
        ("enciaamos", "encia"),
        ("oimos", "oim"),
        ("iremoiria", "iremo"),
        ("adoreicas", "adore"),
        ("aveadas", "ave"),
        ("esseu", "esseu"),
        ("asseiissemos", "assei"),
        ("ieiamos", "ieiam"),
        ("aremoirei", "aremo"),
        ("ezaador", "ezaador"),
        ("imentoei", "imento"),
        ("avaaveis", "ava"),
        ("imentoarem", "imento"),
        ("dormireis", "dorm"),
        ("ardeisses", "arde"),
        ("istadora", "istador"),
        ("viviria", "viv"),
        ("adaastes", "ada"),
        ("iramoesses", "iramo"),
        ("isseiisseis", "issei"),
        ("isteisseis", "iste"),
        ("revis", "rev"),
        ("ivaeremos", "iva"),
        ("arairemos", "ara"),
        ("iamoiam", "iamo"),
    ];

    #[test]
    fn matches_lucene() {
        for (word, want) in CASES {
            assert_eq!(brazilian_stem(word), *want, "stem of {word}");
        }
    }
}
