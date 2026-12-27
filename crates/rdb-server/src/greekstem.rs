//! Greek stemmer: a port of Lucene 10.5.2
//! `org.apache.lucene.analysis.el.GreekStemmer` (Apache License 2.0), which
//! implements the algorithm of Ntais' "Development of a Stemmer for the Greek
//! Language". The input must already be lower-cased by the Greek lower-case
//! filter (final sigma folded to σ, tonos removed). Rule order, exception sets
//! and Lucene's operator-precedence quirks are kept as in the original.

const EXC4: &[&str] = &["θ", "δ", "ελ", "γαλ", "ν", "π", "ιδ", "παρ"];
const EXC6: &[&str] = &[
    "αλ",
    "αδ",
    "ενδ",
    "αμαν",
    "αμμοχαλ",
    "ηθ",
    "ανηθ",
    "αντιδ",
    "φυσ",
    "βρωμ",
    "γερ",
    "εξωδ",
    "καλπ",
    "καλλιν",
    "καταδ",
    "μουλ",
    "μπαν",
    "μπαγιατ",
    "μπολ",
    "μποσ",
    "νιτ",
    "ξικ",
    "συνομηλ",
    "πετσ",
    "πιτσ",
    "πικαντ",
    "πλιατσ",
    "ποστελν",
    "πρωτοδ",
    "σερτ",
    "συναδ",
    "τσαμ",
    "υποδ",
    "φιλον",
    "φυλοδ",
    "χασ",
];
const EXC7: &[&str] = &[
    "αναπ",
    "αποθ",
    "αποκ",
    "αποστ",
    "βουβ",
    "ξεθ",
    "ουλ",
    "πεθ",
    "πικρ",
    "ποτ",
    "σιχ",
    "χ",
];
const EXC8A: &[&str] = &["τρ", "τσ"];
const EXC8B: &[&str] = &[
    "βετερ",
    "βουλκ",
    "βραχμ",
    "γ",
    "δραδουμ",
    "θ",
    "καλπουζ",
    "καστελ",
    "κορμορ",
    "λαοπλ",
    "μωαμεθ",
    "μ",
    "μουσουλμ",
    "ν",
    "ουλ",
    "π",
    "πελεκ",
    "πλ",
    "πολισ",
    "πορτολ",
    "σαρακατσ",
    "σουλτ",
    "τσαρλατ",
    "ορφ",
    "τσιγγ",
    "τσοπ",
    "φωτοστεφ",
    "χ",
    "ψυχοπλ",
    "αγ",
    "ορφ",
    "γαλ",
    "γερ",
    "δεκ",
    "διπλ",
    "αμερικαν",
    "ουρ",
    "πιθ",
    "πουριτ",
    "σ",
    "ζωντ",
    "ικ",
    "καστ",
    "κοπ",
    "λιχ",
    "λουθηρ",
    "μαιντ",
    "μελ",
    "σιγ",
    "σπ",
    "στεγ",
    "τραγ",
    "τσαγ",
    "φ",
    "ερ",
    "αδαπ",
    "αθιγγ",
    "αμηχ",
    "ανικ",
    "ανοργ",
    "απηγ",
    "απιθ",
    "ατσιγγ",
    "βασ",
    "βασκ",
    "βαθυγαλ",
    "βιομηχ",
    "βραχυκ",
    "διατ",
    "διαφ",
    "ενοργ",
    "θυσ",
    "καπνοβιομηχ",
    "καταγαλ",
    "κλιβ",
    "κοιλαρφ",
    "λιβ",
    "μεγλοβιομηχ",
    "μικροβιομηχ",
    "νταβ",
    "ξηροκλιβ",
    "ολιγοδαμ",
    "ολογαλ",
    "πενταρφ",
    "περηφ",
    "περιτρ",
    "πλατ",
    "πολυδαπ",
    "πολυμηχ",
    "στεφ",
    "ταβ",
    "τετ",
    "υπερηφ",
    "υποκοπ",
    "χαμηλοδαπ",
    "ψηλοταβ",
];
const EXC9: &[&str] = &[
    "αβαρ",
    "βεν",
    "εναρ",
    "αβρ",
    "αδ",
    "αθ",
    "αν",
    "απλ",
    "βαρον",
    "ντρ",
    "σκ",
    "κοπ",
    "μπορ",
    "νιφ",
    "παγ",
    "παρακαλ",
    "σερπ",
    "σκελ",
    "συρφ",
    "τοκ",
    "υ",
    "δ",
    "εμ",
    "θαρρ",
    "θ",
];
const EXC12A: &[&str] = &["π", "απ", "συμπ", "ασυμπ", "ακαταπ", "αμεταμφ"];
const EXC12B: &[&str] = &["αλ", "αρ", "εκτελ", "ζ", "μ", "ξ", "παρακαλ", "αρ", "προ", "νισ"];
const EXC13: &[&str] = &["διαθ", "θ", "παρακαταθ", "προσθ", "συνθ"];
const EXC14: &[&str] = &[
    "φαρμακ",
    "χαδ",
    "αγκ",
    "αναρρ",
    "βρομ",
    "εκλιπ",
    "λαμπιδ",
    "λεχ",
    "μ",
    "πατ",
    "ρ",
    "λ",
    "μεδ",
    "μεσαζ",
    "υποτειν",
    "αμ",
    "αιθ",
    "ανηκ",
    "δεσποζ",
    "ενδιαφερ",
    "δε",
    "δευτερευ",
    "καθαρευ",
    "πλε",
    "τσα",
];
const EXC15A: &[&str] = &[
    "αβαστ",
    "πολυφ",
    "αδηφ",
    "παμφ",
    "ρ",
    "ασπ",
    "αφ",
    "αμαλ",
    "αμαλλι",
    "ανυστ",
    "απερ",
    "ασπαρ",
    "αχαρ",
    "δερβεν",
    "δροσοπ",
    "ξεφ",
    "νεοπ",
    "νομοτ",
    "ολοπ",
    "ομοτ",
    "προστ",
    "προσωποπ",
    "συμπ",
    "συντ",
    "τ",
    "υποτ",
    "χαρ",
    "αειπ",
    "αιμοστ",
    "ανυπ",
    "αποτ",
    "αρτιπ",
    "διατ",
    "εν",
    "επιτ",
    "κροκαλοπ",
    "σιδηροπ",
    "λ",
    "ναυ",
    "ουλαμ",
    "ουρ",
    "π",
    "τρ",
    "μ",
];
const EXC15B: &[&str] = &["ψοφ", "ναυλοχ"];
const EXC16: &[&str] = &["ν", "χερσον", "δωδεκαν", "ερημον", "μεγαλον", "επταν"];
const EXC17: &[&str] = &[
    "ασβ",
    "σβ",
    "αχρ",
    "χρ",
    "απλ",
    "αειμν",
    "δυσχρ",
    "ευχρ",
    "κοινοχρ",
    "παλιμψ",
];
const EXC18: &[&str] = &["ν", "ρ", "σπι", "στραβομουτσ", "κακομουτσ", "εξων"];
const EXC19: &[&str] = &["παρασουσ", "φ", "χ", "ωριοπλ", "αζ", "αλλοσουσ", "ασουσ"];

/// Stems a Greek term exactly like Lucene's `GreekStemmer`.
pub fn greek_stem(term: &str) -> String {
    let mut s: Vec<char> = term.chars().collect();
    let len = stem(&mut s);
    s[..len].iter().collect()
}

fn stem(s: &mut [char]) -> usize {
    let mut len = s.len();
    if len < 4 {
        return len;
    }
    let orig_len = len;
    len = rule0(s, len);
    len = rule1(s, len);
    len = rule2(s, len);
    len = rule3(s, len);
    len = rule4(s, len);
    len = rule5(s, len);
    len = rule6(s, len);
    len = rule7(s, len);
    len = rule8(s, len);
    len = rule9(s, len);
    len = rule10(s, len);
    len = rule11(s, len);
    len = rule12(s, len);
    len = rule13(s, len);
    len = rule14(s, len);
    len = rule15(s, len);
    len = rule16(s, len);
    len = rule17(s, len);
    len = rule18(s, len);
    len = rule19(s, len);
    len = rule20(s, len);
    if len == orig_len {
        len = rule21(s, len);
    }
    rule22(s, len)
}

fn ends_with(s: &[char], len: usize, suffix: &str) -> bool {
    let n = suffix.chars().count();
    n <= len && s[len - n..len].iter().copied().eq(suffix.chars())
}

fn ends_any(s: &[char], len: usize, suffixes: &[&str]) -> bool {
    suffixes.iter().any(|x| ends_with(s, len, x))
}

fn in_set(set: &[&str], s: &[char], len: usize) -> bool {
    set.iter().any(|w| w.chars().eq(s[..len].iter().copied()))
}

fn ends_with_vowel(s: &[char], len: usize) -> bool {
    len > 0 && matches!(s[len - 1], 'α' | 'ε' | 'η' | 'ι' | 'ο' | 'υ' | 'ω')
}

fn ends_with_vowel_no_y(s: &[char], len: usize) -> bool {
    len > 0 && matches!(s[len - 1], 'α' | 'ε' | 'η' | 'ι' | 'ο' | 'ω')
}

fn set_tail(s: &mut [char], len: usize, tail: &str) {
    let n = tail.chars().count();
    for (i, c) in tail.chars().enumerate() {
        s[len - n + i] = c;
    }
}

fn rule0(s: &mut [char], len: usize) -> usize {
    if len > 9 && ends_any(s, len, &["καθεστωτοσ", "καθεστωτων"]) {
        return len - 4;
    }
    if len > 8 && ends_any(s, len, &["γεγονοτοσ", "γεγονοτων"]) {
        return len - 4;
    }
    if len > 8 && ends_with(s, len, "καθεστωτα") {
        return len - 3;
    }
    if len > 7 && ends_any(s, len, &["τατογιου", "τατογιων"]) {
        return len - 4;
    }
    if len > 7 && ends_with(s, len, "γεγονοτα") {
        return len - 3;
    }
    if len > 7 && ends_with(s, len, "καθεστωσ") {
        return len - 2;
    }
    // Lucene's parenthesization only applies the length check to the first suffix.
    if (len > 6 && ends_with(s, len, "σκαγιου"))
        || ends_any(
            s,
            len,
            &[
                "σκαγιων",
                "ολογιου",
                "ολογιων",
                "κρεατοσ",
                "κρεατων",
                "περατοσ",
                "περατων",
                "τερατοσ",
                "τερατων",
            ],
        )
    {
        return len - 4;
    }
    if len > 6 && ends_with(s, len, "τατογια") {
        return len - 3;
    }
    if len > 6 && ends_with(s, len, "γεγονοσ") {
        return len - 2;
    }
    if len > 5 && ends_any(s, len, &["φαγιου", "φαγιων", "σογιου", "σογιων"]) {
        return len - 4;
    }
    if len > 5 && ends_any(s, len, &["σκαγια", "ολογια", "κρεατα", "περατα", "τερατα"]) {
        return len - 3;
    }
    if len > 4 && ends_any(s, len, &["φαγια", "σογια", "φωτοσ", "φωτων"]) {
        return len - 3;
    }
    if len > 4 && ends_any(s, len, &["κρεασ", "περασ", "τερασ"]) {
        return len - 2;
    }
    if len > 3 && ends_with(s, len, "φωτα") {
        return len - 2;
    }
    if len > 2 && ends_with(s, len, "φωσ") {
        return len - 1;
    }
    len
}

fn rule1(s: &mut [char], mut len: usize) -> usize {
    if len > 4 && ends_any(s, len, &["αδεσ", "αδων"]) {
        len -= 4;
        if !ends_any(
            s,
            len,
            &[
                "οκ",
                "μαμ",
                "μαν",
                "μπαμπ",
                "πατερ",
                "γιαγι",
                "νταντ",
                "κυρ",
                "θει",
                "πεθερ",
            ],
        ) {
            len += 2; // add back -αδ
        }
    }
    len
}

fn rule2(s: &mut [char], mut len: usize) -> usize {
    if len > 4 && ends_any(s, len, &["εδεσ", "εδων"]) {
        len -= 4;
        if ends_any(s, len, &["οπ", "ιπ", "εμπ", "υπ", "γηπ", "δαπ", "κρασπ", "μιλ"]) {
            len += 2; // add back -εδ
        }
    }
    len
}

fn rule3(s: &mut [char], mut len: usize) -> usize {
    if len > 5 && ends_any(s, len, &["ουδεσ", "ουδων"]) {
        len -= 5;
        if ends_any(
            s,
            len,
            &[
                "αρκ",
                "καλιακ",
                "πεταλ",
                "λιχ",
                "πλεξ",
                "σκ",
                "σ",
                "φλ",
                "φρ",
                "βελ",
                "λουλ",
                "χν",
                "σπ",
                "τραγ",
                "φε",
            ],
        ) {
            len += 3; // add back -ουδ
        }
    }
    len
}

fn rule4(s: &mut [char], mut len: usize) -> usize {
    if len > 3 && ends_any(s, len, &["εωσ", "εων"]) {
        len -= 3;
        if in_set(EXC4, s, len) {
            len += 1; // add back -ε
        }
    }
    len
}

fn rule5(s: &mut [char], mut len: usize) -> usize {
    if len > 2 && ends_with(s, len, "ια") {
        len -= 2;
        if ends_with_vowel(s, len) {
            len += 1; // add back -ι
        }
    } else if len > 3 && ends_any(s, len, &["ιου", "ιων"]) {
        len -= 3;
        if ends_with_vowel(s, len) {
            len += 1; // add back -ι
        }
    }
    len
}

fn rule6(s: &mut [char], mut len: usize) -> usize {
    let mut removed = false;
    if len > 3 && ends_any(s, len, &["ικα", "ικο"]) {
        len -= 3;
        removed = true;
    } else if len > 4 && ends_any(s, len, &["ικου", "ικων"]) {
        len -= 4;
        removed = true;
    }
    if removed && (ends_with_vowel(s, len) || in_set(EXC6, s, len)) {
        len += 2; // add back -ικ
    }
    len
}

fn rule7(s: &mut [char], mut len: usize) -> usize {
    if len == 5 && ends_with(s, len, "αγαμε") {
        return len - 1;
    }
    if len > 7 && ends_with(s, len, "ηθηκαμε") {
        len -= 7;
    } else if len > 6 && ends_with(s, len, "ουσαμε") {
        len -= 6;
    } else if len > 5 && ends_any(s, len, &["αγαμε", "ησαμε", "ηκαμε"]) {
        len -= 5;
    }
    if len > 3 && ends_with(s, len, "αμε") {
        len -= 3;
        if in_set(EXC7, s, len) {
            len += 2; // add back -αμ
        }
    }
    len
}

fn rule8(s: &mut [char], mut len: usize) -> usize {
    let mut removed = false;
    // Lucene's parenthesization only applies the length check to the first suffix.
    if len > 8 && ends_with(s, len, "ιουντανε") {
        len -= 8;
        removed = true;
    } else if (len > 7 && ends_with(s, len, "ιοντανε")) || ends_any(s, len, &["ουντανε", "ηθηκανε"])
    {
        len -= 7;
        removed = true;
    } else if (len > 6 && ends_with(s, len, "ιοτανε")) || ends_any(s, len, &["οντανε", "ουσανε"]) {
        len -= 6;
        removed = true;
    } else if (len > 5 && ends_with(s, len, "αγανε")) || ends_any(s, len, &["ησανε", "οτανε", "ηκανε"])
    {
        len -= 5;
        removed = true;
    }
    if removed && in_set(EXC8A, s, len) {
        len += 4;
        set_tail(s, len, "αγαν");
    }
    if len > 3 && ends_with(s, len, "ανε") {
        len -= 3;
        if ends_with_vowel_no_y(s, len) || in_set(EXC8B, s, len) {
            len += 2; // add back -αν
        }
    }
    len
}

fn rule9(s: &mut [char], mut len: usize) -> usize {
    if len > 5 && ends_with(s, len, "ησετε") {
        len -= 5;
    }
    if len > 3 && ends_with(s, len, "ετε") {
        len -= 3;
        if in_set(EXC9, s, len)
            || ends_with_vowel_no_y(s, len)
            || ends_any(
                s,
                len,
                &[
                    "οδ",
                    "αιρ",
                    "φορ",
                    "ταθ",
                    "διαθ",
                    "σχ",
                    "ενδ",
                    "ευρ",
                    "τιθ",
                    "υπερθ",
                    "ραθ",
                    "ενθ",
                    "ροθ",
                    "σθ",
                    "πυρ",
                    "αιν",
                    "συνδ",
                    "συν",
                    "συνθ",
                    "χωρ",
                    "πον",
                    "βρ",
                    "καθ",
                    "ευθ",
                    "εκθ",
                    "νετ",
                    "ρον",
                    "αρκ",
                    "βαρ",
                    "βολ",
                    "ωφελ",
                ],
            )
        {
            len += 2; // add back -ετ
        }
    }
    len
}

fn rule10(s: &mut [char], mut len: usize) -> usize {
    if len > 5 && ends_any(s, len, &["οντασ", "ωντασ"]) {
        len -= 5;
        if len == 3 && ends_with(s, len, "αρχ") {
            len += 3; // add back *ντ
            s[len - 3] = 'ο';
        }
        if ends_with(s, len, "κρε") {
            len += 3; // add back *ντ
            s[len - 3] = 'ω';
        }
    }
    len
}

fn rule11(s: &mut [char], mut len: usize) -> usize {
    if len > 6 && ends_with(s, len, "ομαστε") {
        len -= 6;
        if len == 2 && ends_with(s, len, "ον") {
            len += 5; // add back -ομαστ
        }
    } else if len > 7 && ends_with(s, len, "ιομαστε") {
        len -= 7;
        if len == 2 && ends_with(s, len, "ον") {
            len += 5;
            set_tail(s, len, "ομαστ");
        }
    }
    len
}

fn rule12(s: &mut [char], mut len: usize) -> usize {
    if len > 5 && ends_with(s, len, "ιεστε") {
        len -= 5;
        if in_set(EXC12A, s, len) {
            len += 4; // add back -ιεστ
        }
    }
    if len > 4 && ends_with(s, len, "εστε") {
        len -= 4;
        if in_set(EXC12B, s, len) {
            len += 3; // add back -εστ
        }
    }
    len
}

fn rule13(s: &mut [char], mut len: usize) -> usize {
    if len > 6 && ends_with(s, len, "ηθηκεσ") {
        len -= 6;
    } else if len > 5 && ends_any(s, len, &["ηθηκα", "ηθηκε"]) {
        len -= 5;
    }
    let mut removed = false;
    if len > 4 && ends_with(s, len, "ηκεσ") {
        len -= 4;
        removed = true;
    } else if len > 3 && ends_any(s, len, &["ηκα", "ηκε"]) {
        len -= 3;
        removed = true;
    }
    if removed && (in_set(EXC13, s, len) || ends_any(s, len, &["σκωλ", "σκουλ", "ναρθ", "σφ", "οθ", "πιθ"]))
    {
        len += 2; // add back the -ηκ
    }
    len
}

fn rule14(s: &mut [char], mut len: usize) -> usize {
    let mut removed = false;
    if len > 5 && ends_with(s, len, "ουσεσ") {
        len -= 5;
        removed = true;
    } else if len > 4 && ends_any(s, len, &["ουσα", "ουσε"]) {
        len -= 4;
        removed = true;
    }
    if removed
        && (in_set(EXC14, s, len)
            || ends_with_vowel(s, len)
            || ends_any(
                s,
                len,
                &[
                    "ποδαρ",
                    "βλεπ",
                    "πανταχ",
                    "φρυδ",
                    "μαντιλ",
                    "μαλλ",
                    "κυματ",
                    "λαχ",
                    "ληγ",
                    "φαγ",
                    "ομ",
                    "πρωτ",
                ],
            ))
    {
        len += 3; // add back -ουσ
    }
    len
}

fn rule15(s: &mut [char], mut len: usize) -> usize {
    let mut removed = false;
    if len > 4 && ends_with(s, len, "αγεσ") {
        len -= 4;
        removed = true;
    } else if len > 3 && ends_any(s, len, &["αγα", "αγε"]) {
        len -= 3;
        removed = true;
    }
    if removed {
        let cond1 = in_set(EXC15A, s, len)
            || ends_any(
                s,
                len,
                &["οφ", "πελ", "χορτ", "λλ", "σφ", "ρπ", "φρ", "πρ", "λοχ", "σμην"],
            );
        let cond2 = in_set(EXC15B, s, len) || ends_with(s, len, "κολλ");
        if cond1 && !cond2 {
            len += 2; // add back -αγ
        }
    }
    len
}

fn rule16(s: &mut [char], mut len: usize) -> usize {
    let mut removed = false;
    if len > 4 && ends_with(s, len, "ησου") {
        len -= 4;
        removed = true;
    } else if len > 3 && ends_any(s, len, &["ησε", "ησα"]) {
        len -= 3;
        removed = true;
    }
    if removed && in_set(EXC16, s, len) {
        len += 2; // add back -ησ
    }
    len
}

fn rule17(s: &mut [char], mut len: usize) -> usize {
    if len > 4 && ends_with(s, len, "ηστε") {
        len -= 4;
        if in_set(EXC17, s, len) {
            len += 3; // add back the -ηστ
        }
    }
    len
}

fn rule18(s: &mut [char], mut len: usize) -> usize {
    let mut removed = false;
    if len > 6 && ends_any(s, len, &["ησουνε", "ηθουνε"]) {
        len -= 6;
        removed = true;
    } else if len > 4 && ends_with(s, len, "ουνε") {
        len -= 4;
        removed = true;
    }
    if removed && in_set(EXC18, s, len) {
        len += 3;
        set_tail(s, len, "ουν");
    }
    len
}

fn rule19(s: &mut [char], mut len: usize) -> usize {
    let mut removed = false;
    if len > 6 && ends_any(s, len, &["ησουμε", "ηθουμε"]) {
        len -= 6;
        removed = true;
    } else if len > 4 && ends_with(s, len, "ουμε") {
        len -= 4;
        removed = true;
    }
    if removed && in_set(EXC19, s, len) {
        len += 3;
        set_tail(s, len, "ουμ");
    }
    len
}

fn rule20(s: &mut [char], len: usize) -> usize {
    if len > 5 && ends_any(s, len, &["ματων", "ματοσ"]) {
        len - 3
    } else if len > 4 && ends_with(s, len, "ματα") {
        len - 2
    } else {
        len
    }
}

fn rule21(s: &mut [char], len: usize) -> usize {
    if len > 9 && ends_with(s, len, "ιοντουσαν") {
        return len - 9;
    }
    if len > 8 && ends_any(s, len, &["ιομασταν", "ιοσασταν", "ιουμαστε", "οντουσαν"]) {
        return len - 8;
    }
    if len > 7
        && ends_any(
            s,
            len,
            &[
                "ιεμαστε",
                "ιεσαστε",
                "ιομουνα",
                "ιοσαστε",
                "ιοσουνα",
                "ιουνται",
                "ιουνταν",
                "ηθηκατε",
                "ομασταν",
                "οσασταν",
                "ουμαστε",
            ],
        )
    {
        return len - 7;
    }
    if len > 6
        && ends_any(
            s,
            len,
            &[
                "ιομουν",
                "ιονταν",
                "ιοσουν",
                "ηθειτε",
                "ηθηκαν",
                "ομουνα",
                "οσαστε",
                "οσουνα",
                "ουνται",
                "ουνταν",
                "ουσατε",
            ],
        )
    {
        return len - 6;
    }
    if len > 5
        && ends_any(
            s,
            len,
            &[
                "αγατε",
                "ιεμαι",
                "ιεται",
                "ιεσαι",
                "ιοταν",
                "ιουμα",
                "ηθεισ",
                "ηθουν",
                "ηκατε",
                "ησατε",
                "ησουν",
                "ομουν",
                "ονται",
                "ονταν",
                "οσουν",
                "ουμαι",
                "ουσαν",
            ],
        )
    {
        return len - 5;
    }
    if len > 4
        && ends_any(
            s,
            len,
            &[
                "αγαν", "αμαι", "ασαι", "αται", "ειτε", "εσαι", "εται", "ηδεσ", "ηδων", "ηθει", "ηκαν", "ησαν", "ησει",
                "ησεσ", "ομαι", "οταν",
            ],
        )
    {
        return len - 4;
    }
    if len > 3 && ends_any(s, len, &["αει", "εισ", "ηθω", "ησω", "ουν", "ουσ"]) {
        return len - 3;
    }
    if len > 2
        && ends_any(
            s,
            len,
            &["αν", "ασ", "αω", "ει", "εσ", "ησ", "οι", "οσ", "ου", "υσ", "ων"],
        )
    {
        return len - 2;
    }
    if len > 1 && ends_with_vowel(s, len) {
        return len - 1;
    }
    len
}

fn rule22(s: &mut [char], len: usize) -> usize {
    if ends_any(s, len, &["εστερ", "εστατ"]) {
        return len - 5;
    }
    if ends_any(s, len, &["οτερ", "οτατ", "υτερ", "υτατ", "ωτερ", "ωτατ"]) {
        return len - 4;
    }
    len
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Expected stems were produced by Elasticsearch 9.5.7 (Lucene 10.5.2).
    const CASES: &[(&str, &str)] = &[
        ("αγαπη", "αγαπ"),
        ("ανθρωποσ", "ανθρωπ"),
        ("ανθρωποι", "ανθρωπ"),
        ("ανθρωπων", "ανθρωπ"),
        ("θαλασσα", "θαλασσ"),
        ("θαλασσεσ", "θαλασσ"),
        ("πολεμοσ", "πολεμ"),
        ("πολεμου", "πολεμ"),
        ("ελληνικα", "ελλην"),
        ("ελληνικοσ", "ελληνικ"),
        ("ελληνικων", "ελλην"),
        ("κυβερνηση", "κυβερνησ"),
        ("κυβερνησεισ", "κυβερνησ"),
        ("εργαζομαι", "εργαζ"),
        ("δουλευουμε", "δουλευ"),
        ("δουλευουνε", "δουλευ"),
        ("τραγουδια", "τραγουδ"),
        ("τραγουδι", "τραγουδ"),
        ("παιδια", "παιδ"),
        ("παιδιου", "παιδ"),
        ("γιαγιαδεσ", "γιαγι"),
        ("μαμαδεσ", "μαμ"),
        ("παπαδεσ", "παπαδ"),
        ("καφεδεσ", "καφ"),
        ("καφεδων", "καφ"),
        ("ψαραδεσ", "ψαραδ"),
        ("μπαμπαδων", "μπαμπ"),
        ("ουρανοσ", "ουραν"),
        ("ουρανου", "ουραν"),
        ("ουρανων", "ουραν"),
        ("γραφω", "γραφ"),
        ("γραφεισ", "γραφ"),
        ("γραφει", "γραφ"),
        ("γραφουμε", "γραφ"),
        ("γραφετε", "γραφ"),
        ("γραφουν", "γραφ"),
        ("εγραψα", "εγραψ"),
        ("εγραψαμε", "εγραψ"),
        ("γραφτηκε", "γραφτ"),
        ("γραφτηκαν", "γραφτ"),
        ("διαβαζω", "διαβαζ"),
        ("διαβαζουμε", "διαβαζ"),
        ("διαβασαμε", "διαβασ"),
        ("διαβαστηκε", "διαβαστ"),
        ("σπιτι", "σπιτ"),
        ("σπιτια", "σπιτ"),
        ("σπιτιου", "σπιτ"),
        ("σχολειο", "σχολει"),
        ("σχολεια", "σχολει"),
        ("σχολειων", "σχολει"),
        ("πολη", "πολ"),
        ("πολεισ", "πολ"),
        ("πολεων", "πολ"),
        ("πολιτικη", "πολιτικ"),
        ("πολιτικοσ", "πολιτικ"),
        ("πολιτικων", "πολιτ"),
        ("οικονομια", "οικονομ"),
        ("οικονομικα", "οικονομ"),
        ("οικονομικοσ", "οικονομικ"),
        ("μαθηματα", "μαθημα"),
        ("μαθηματων", "μαθημα"),
        ("ονομα", "ονομ"),
        ("ονοματα", "ονομα"),
        ("ονοματοσ", "ονομα"),
        ("ομορφοτεροσ", "ομορφ"),
        ("ομορφοτατοσ", "ομορφ"),
        ("καλυτεροσ", "καλ"),
        ("μεγαλυτερεσ", "μεγαλ"),
        ("ωραιοτερη", "ωραι"),
        ("ταχυτερα", "ταχ"),
        ("αγαπουσα", "αγαπ"),
        ("αγαπουσε", "αγαπ"),
        ("αγαπουσεσ", "αγαπ"),
        ("αγαπησε", "αγαπ"),
        ("αγαπησα", "αγαπ"),
        ("αγαπησου", "αγαπ"),
        ("αγαπηστε", "αγαπ"),
        ("αγαπηθηκε", "αγαπ"),
        ("αγαπηθηκεσ", "αγαπ"),
        ("ερχοντουσαν", "ερχ"),
        ("μποσδραδουμ", "μποσδραδουμ"),
        ("ωτατι", ""),
        ("ευχρπρωτοδ", "ευχρπρωτοδ"),
        ("τερασεδεσ", "τερασ"),
        ("ιεμαστευ", "ιεμαστε"),
        ("ασουλαμ", "ασουλαμ"),
        ("ρον", "ρον"),
        ("ησι", "ησι"),
        ("ολογιωνφαγ", "ολογιωνφαγ"),
        ("ξεφασ", "ξεφ"),
        ("μπαγιατηκα", "μπαγιατ"),
        ("ιωνσογιων", "ιωνσο"),
        ("ησατευ", "ησατε"),
        ("χω", "χω"),
        ("ησωασ", "ησω"),
        ("ιομουνε", "ιομ"),
        ("φορν", "φορν"),
        ("ηκετρ", "ηκετρ"),
        ("μιλβραχυκ", "μιλβραχυκ"),
        ("ηκεσυσ", "ηκεσ"),
        ("σερτυ", "σερτ"),
        ("υτερολογιων", "υτερολο"),
        ("υποκοπ", "υποκοπ"),
        ("αρτιπφιλον", "αρτιπφιλον"),
        ("ησετεοσουνα", "ησετε"),
        ("αμανοντανε", "αμαν"),
        ("παρακαλουσεσ", "παρακαλ"),
        ("αειππικρ", "αειππικρ"),
        ("ονταστοκ", "ονταστοκ"),
        ("θαρρυ", "θαρρ"),
        ("υποτεινσφ", "υποτεινσφ"),
        ("ερχεκλιπ", "ερχεκλιπ"),
        ("φεαιρ", "φεαιρ"),
        ("ασο", "ασο"),
        ("ηδεσσκελ", "ηδεσσκελ"),
        ("τπερατα", "τπερ"),
        ("δερβενβεν", "δερβενβεν"),
        ("αινλεχ", "αινλεχ"),
        ("ηθσογιων", "ηθσο"),
        ("νη", "νη"),
        ("λιβαδαπ", "λιβαδαπ"),
        ("ολογιαασαι", "ολογια"),
        ("αιμοστα", "αιμοστ"),
        ("παρακαλουνται", "παρακαλ"),
        ("τρεχπαλιμψ", "τρεχπαλιμψ"),
        ("ουμεη", "ουμε"),
        ("υποκοππερατοσ", "υποκοππερ"),
        ("σμηνιομουνα", "σμην"),
        ("τσιγγα", "τσιγγ"),
        ("χερσονφαρμακ", "χερσονφαρμακ"),
        ("μουληθεισ", "μουλ"),
        ("ρονοθ", "ρονοθ"),
        ("αδωνκρεατα", "αδωνκρε"),
        ("ουδεστσιγγ", "ουδεστσιγγ"),
        ("ηστειεστε", "ηστε"),
        ("ποστελνηθει", "ποστελν"),
        ("χαση", "χασ"),
        ("φυασ", "φυ"),
        ("δροσοπηκεσ", "δροσοπ"),
        ("κυματπρωτ", "κυματπρωτ"),
        ("ονταικαθεστωτα", "ονταικαθεστ"),
        ("ουνψοφ", "ουνψοφ"),
        ("εσαιορφ", "εσαιορφ"),
        ("αρκβραχυκ", "αρκβραχυκ"),
        ("καλλινα", "καλλιν"),
        ("καταδα", "καταδ"),
        ("βρωμησω", "βρωμ"),
        ("σιδηροπκαταγαλ", "σιδηροπκαταγαλ"),
        ("ασαιεσ", "ασαι"),
        ("χραειμν", "χραειμν"),
        ("ηκεικων", "ηκεικ"),
        ("αγααγα", "αγα"),
        ("ουσατεκυματ", "ουσατεκυματ"),
        ("ερχολιγοδαμ", "ερχολιγοδαμ"),
        ("ωριοπλαρχ", "ωριοπλαρχ"),
        ("εξωδαπ", "εξωδαπ"),
        ("αμερικανμουλ", "αμερικανμουλ"),
        ("αμεταμφπατ", "αμεταμφπατ"),
        ("τσαηθουμε", "τσα"),
        ("προστκαλπουζ", "προστκαλπουζ"),
        ("οδασ", "οδ"),
        ("ουιοσουν", "ου"),
        ("οτατω", ""),
        ("μπανουμαι", "μπαν"),
        ("αινπλεξ", "αινπλεξ"),
        ("περατοσομοτ", "περατοσομοτ"),
        ("καθεστωτα", "καθεστ"),
        ("βαρονλουλ", "βαρονλουλ"),
        ("εισμελ", "εισμελ"),
        ("υποκοπε", "υποκοπ"),
        ("αειπαδων", "αειπαδ"),
        ("καλπουζασ", "καλπουζ"),
        ("χερσονδυσχρ", "χερσονδυσχρ"),
        ("ουσαμεερημον", "ουσαμεερημον"),
        ("ομαστεβολ", "ομαστεβολ"),
        ("ησατεπαρασουσ", "ησατεπαρασ"),
        ("αμαντρ", "αμαντρ"),
        ("σβαφ", "σβαφ"),
        ("πιθξ", "πιθξ"),
        ("συνδαβαρ", "συνδαβαρ"),
        ("ηθειτεχορτ", "ηθειτεχορτ"),
        ("τσστεφ", "τσστεφ"),
        ("επιτο", "επιτ"),
        ("προστε", "προστ"),
        ("υποκοπτατογια", "υποκοπτατο"),
        ("δεηασ", "δεη"),
        ("διπλμουλ", "διπλμουλ"),
        ("ουμαστευ", "ουμαστε"),
        ("ορφικο", "ορφ"),
        ("κυβερνησε", "κυβερν"),
        ("μποσκαλπουζ", "μποσκαλπουζ"),
        ("παρακαλαμαν", "παρακαλαμ"),
        ("αμο", "αμο"),
        ("ολογιουανοργ", "ολογιουανοργ"),
        ("ρε", "ρε"),
        ("πατκρεατα", "πατκρε"),
        ("ασπασ", "ασπ"),
        ("σαρακατσβλεπ", "σαρακατσβλεπ"),
        ("ουσεσ", "ουσ"),
        ("πικαντλαχ", "πικαντλαχ"),
    ];

    #[test]
    fn matches_lucene() {
        for (word, want) in CASES {
            assert_eq!(greek_stem(word), *want, "stem of {word}");
        }
    }
}
