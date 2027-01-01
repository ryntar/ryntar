//! Folding of letters: what `asciifolding`, `icu_folding` and `icu_normalizer` make of a text, and the cases and
//! spaces of Java. The tables (`data/folding`) hold what Elasticsearch 9.5.7 makes of each character; the rest is
//! Unicode: decomposition, case folding, digits.

use rdb_common::sync::LazyLock;
use unicode_normalization::UnicodeNormalization;

/// Lines of `form TAB character character ...` (in hexadecimal), by character.
type Table = Vec<(char, &'static str)>;

fn table(text: &'static str) -> Table {
    let mut all: Table = Vec::new();
    for line in text.lines() {
        let Some((form, chars)) = line.split_once('\t') else {
            continue;
        };
        all.extend(chars.split(' ').filter_map(hex).map(|c| (c, form)));
    }
    all.sort_unstable();
    all
}

fn hex(s: &str) -> Option<char> {
    char::from_u32(u32::from_str_radix(s, 16).ok()?)
}

fn found(table: &Table, c: char) -> Option<&'static str> {
    table.binary_search_by_key(&c, |e| e.0).ok().map(|i| table[i].1)
}

/// `ASCIIFoldingFilter` of Lucene: letters, digits and signs that have a form in ASCII get it, each character on its
/// own. Others stay as they are, with their marks.
pub fn ascii(s: &str) -> String {
    static TABLE: LazyLock<Table> = LazyLock::new(|| table(include_str!("../data/folding/ascii.txt")));
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match found(&TABLE, c) {
            Some(form) if !c.is_ascii() => out.push_str(form),
            _ => out.push(c),
        }
    }
    out
}

/// What `icu_folding` leaves out: marks and letters that modify others.
fn dropped(c: char) -> bool {
    static RANGES: LazyLock<Vec<(char, char)>> = LazyLock::new(|| {
        include_str!("../data/folding/icu_drop.txt")
            .split_whitespace()
            .filter_map(|r| {
                let (a, b) = r.split_once('-').unwrap_or((r, r));
                Some((hex(a)?, hex(b)?))
            })
            .collect()
    });
    let after = RANGES.partition_point(|r| r.0 <= c);
    after > 0 && c <= RANGES[after - 1].1
}

/// `icu_folding`: NFKC_Casefold, then the foldings of UTR #30: without diacritics, digits of any script as ASCII,
/// letters as those they are a form of.
pub fn icu(s: &str) -> String {
    static TABLE: LazyLock<Table> = LazyLock::new(|| table(include_str!("../data/folding/icu.txt")));
    if s.is_ascii() && !s.contains(['^', '`']) {
        return s.to_ascii_lowercase();
    }
    let mut out = String::with_capacity(s.len());
    for c in normalized(s, Form::NfkcCf).nfd().filter(|c| !dropped(*c)) {
        if c.is_ascii() {
            out.push(c);
        } else if let Some(form) = found(&TABLE, c) {
            out.push_str(form);
        } else {
            out.push(crate::analysis::ascii_digit(c).unwrap_or(c));
        }
    }
    out.nfc().collect()
}

/// `name` of `icu_normalizer`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Form {
    Nfc,
    Nfkc,
    NfkcCf,
}

pub fn normalized(s: &str, form: Form) -> String {
    match form {
        Form::Nfc => s.nfc().collect(),
        Form::Nfkc => s.nfkc().collect(),
        Form::NfkcCf => {
            let mut out = String::with_capacity(s.len());
            for c in s.nfkc().filter(|c| !crate::analysis::default_ignorable(*c)) {
                fold_case(c, |l| out.push(l));
            }
            // (a folded letter may be one that has a compatibility form, or compose with the next)
            match out.is_ascii() {
                true => out,
                false => out.nfkc().collect(),
            }
        }
    }
}

/// The full case folding of Unicode (CaseFolding.txt, C and F).
pub fn fold_case(c: char, mut to: impl FnMut(char)) {
    match c {
        // (its capital is the letter `I`)
        '\u{131}' => to(c),
        // the capitals of Cherokee stand for both cases
        '\u{13A0}'..='\u{13F5}' => to(c),
        '\u{AB70}'..='\u{ABBF}' | '\u{13F8}'..='\u{13FD}' => c.to_uppercase().for_each(to),
        c if c.is_ascii() => to(c.to_ascii_lowercase()),
        // (small letters that share a capital fold to one)
        c => c
            .to_lowercase()
            .flat_map(char::to_uppercase)
            .flat_map(char::to_lowercase)
            .for_each(to),
    }
}

/// `Character.toUpperCase`: one character for one.
pub fn upper(c: char) -> char {
    let title = |by: u32| char::from_u32(c as u32 + by).unwrap_or(c);
    match c {
        '\u{1F80}'..='\u{1F87}' | '\u{1F90}'..='\u{1F97}' | '\u{1FA0}'..='\u{1FA7}' => title(8),
        '\u{1FB3}' | '\u{1FC3}' | '\u{1FF3}' => title(9),
        c => {
            let mut all = c.to_uppercase();
            match (all.next(), all.next()) {
                (Some(u), None) => u,
                _ => c,
            }
        }
    }
}

/// `Character.isWhitespace`: not the spaces that keep words together.
pub fn is_space(c: char) -> bool {
    matches!(c,
        '\t'..='\r' | '\u{1C}'..=' ' | '\u{1680}' | '\u{2000}'..='\u{2006}' | '\u{2008}'..='\u{200A}'
        | '\u{2028}' | '\u{2029}' | '\u{205F}' | '\u{3000}')
}

/// `token_chars` of the n-gram tokenizers.
#[derive(Clone, Debug, Default)]
pub struct Classes {
    /// the general categories, a bit for each
    categories: u32,
    space: bool,
    /// in order, each once
    custom: Vec<char>,
}

/// The names of the general categories, as Elasticsearch has them.
const CATEGORIES: [(&str, unicode_general_category::GeneralCategory); 30] = {
    use unicode_general_category::GeneralCategory as G;
    [
        ("uppercase_letter", G::UppercaseLetter),
        ("lowercase_letter", G::LowercaseLetter),
        ("titlecase_letter", G::TitlecaseLetter),
        ("modifier_letter", G::ModifierLetter),
        ("other_letter", G::OtherLetter),
        ("decimal_digit_number", G::DecimalNumber),
        ("start_punctuation", G::OpenPunctuation),
        ("end_punctuation", G::ClosePunctuation),
        ("other_punctuation", G::OtherPunctuation),
        ("connector_punctuation", G::ConnectorPunctuation),
        ("dash_punctuation", G::DashPunctuation),
        ("initial_quote_punctuation", G::InitialPunctuation),
        ("final_quote_punctuation", G::FinalPunctuation),
        ("currency_symbol", G::CurrencySymbol),
        ("math_symbol", G::MathSymbol),
        ("other_symbol", G::OtherSymbol),
        ("modifier_symbol", G::ModifierSymbol),
        ("non_spacing_mark", G::NonspacingMark),
        ("enclosing_mark", G::EnclosingMark),
        ("combining_spacing_mark", G::SpacingMark),
        ("letter_number", G::LetterNumber),
        ("other_number", G::OtherNumber),
        ("space_separator", G::SpaceSeparator),
        ("line_separator", G::LineSeparator),
        ("paragraph_separator", G::ParagraphSeparator),
        ("control", G::Control),
        ("format", G::Format),
        ("private_use", G::PrivateUse),
        ("surrogate", G::Surrogate),
        ("unassigned", G::Unassigned),
    ]
};

impl Classes {
    /// No names: every character.
    pub fn new(names: &[String], custom: Option<&str>) -> Result<Classes, String> {
        let mut of = Classes::default();
        let bits = |r: std::ops::Range<u32>| (1u32 << r.end) - (1u32 << r.start);
        let mut read = false;
        for name in names {
            let lower = name.trim().to_lowercase();
            of.categories |= match lower.as_str() {
                "letter" => bits(0..5),
                "digit" => bits(5..6),
                "punctuation" => bits(6..13),
                "symbol" => bits(13..17),
                "whitespace" => {
                    of.space = true;
                    0
                }
                "custom" => {
                    let chars = custom
                        .filter(|c| !c.is_empty())
                        .ok_or("Token type: 'custom' requires setting `custom_token_chars`")?;
                    // (a character of Java has 16 bits)
                    if !std::mem::replace(&mut read, true) {
                        of.custom = chars.chars().filter(|c| c.len_utf16() == 1).collect();
                        of.custom.sort_unstable();
                        of.custom.dedup();
                    }
                    0
                }
                other => match CATEGORIES.iter().position(|c| c.0 == other) {
                    Some(i) => 1 << i,
                    None => {
                        let known: Vec<&str> = ["custom", "digit", "letter", "punctuation", "symbol", "whitespace"]
                            .into_iter()
                            .chain(CATEGORIES.iter().map(|c| c.0))
                            .collect();
                        return Err(format!(
                            "Unknown token type: '{lower}', must be one of [{}]",
                            known.join(", ")
                        ));
                    }
                },
            };
        }
        if names.is_empty() {
            of.categories = u32::MAX;
        }
        Ok(of)
    }

    pub fn has(&self, c: char) -> bool {
        if self.categories == u32::MAX {
            return true;
        }
        let category = unicode_general_category::get_general_category(c);
        let at = CATEGORIES.iter().position(|k| k.1 == category);
        at.is_some_and(|i| self.categories >> i & 1 == 1)
            || (self.space && is_space(c))
            || self.custom.binary_search(&c).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn letters_fold_as_in_elasticsearch() {
        assert_eq!(
            ascii("Größe ÆØŁđ йё άλ “q” ⅓ ① ĳ ﬁ e\u{301} é"),
            "Grosse AEOLd йё άλ \"q\" ⅓ 1 ij fi e\u{301} e"
        );
        for (s, want) in [
            ("ΛΌΓΟΣ", "λογοσ"),
            ("λόγος", "λογοσ"),
            ("Straße ÅÄÖ é", "strasse aao e"),
            ("ဘ္", "ဘ"),
            ("٣۴", "34"),
            ("A^b`", "ab"),
            ("ıİ", "ii"),
        ] {
            assert_eq!(icu(s), want, "{s}");
        }
        for (s, form, want) in [
            (
                "Straße ﬁ ς a\u{ad}b İ Ꭰꭰ ı",
                Form::NfkcCf,
                "strasse fi σ ab i\u{307} ᎠᎠ ı",
            ),
            ("Straße ﬁ e\u{301}", Form::Nfkc, "Straße fi é"),
            ("ﬁ e\u{301}", Form::Nfc, "ﬁ é"),
        ] {
            assert_eq!(normalized(s, form), want, "{s}");
        }
        assert_eq!("ßŉςᾀı".chars().map(upper).collect::<String>(), "ßŉΣᾈI");
    }

    #[test]
    fn classes_of_characters() {
        let of = |names: &[&str], custom: Option<&str>| {
            let names: Vec<String> = names.iter().map(|s| s.to_string()).collect();
            let c = Classes::new(&names, custom)?;
            Ok::<String, String>("a1 _$^\u{a0}…😀".chars().filter(|x| c.has(*x)).collect())
        };
        assert_eq!(of(&["letter"], None).unwrap(), "a");
        assert_eq!(of(&["DIGIT", "whitespace"], None).unwrap(), "1 ");
        assert_eq!(of(&["punctuation"], None).unwrap(), "_…");
        assert_eq!(of(&["symbol"], None).unwrap(), "$^😀");
        assert_eq!(of(&["custom", "math_symbol"], Some("_1😀")).unwrap(), "1_");
        assert_eq!(of(&[], None).unwrap(), "a1 _$^\u{a0}…😀");
        assert!(of(&["custom"], None).unwrap_err().contains("custom_token_chars"));
        assert!(of(&["foo"], None).unwrap_err().starts_with("Unknown token type: 'foo'"));
    }
}
