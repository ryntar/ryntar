//! Tests of all that can hold another value: each kind of value, of object, of function, each in itself a hundred
//! thousand times over, and each put into itself by every way there is.
use super::held::ALIVE;
use super::misc::Obj;
use super::*;
use serde_json::json;

/// `kind` tells the name of a kind of [`Obj`], of which `KINDS` are all: one more does not compile until it is here, and
/// then the test wants a script for it.
macro_rules! kinds {
    ($($of:pat => $name:literal,)*) => {
        fn kind(o: &Obj) -> &'static str {
            match o {
                $($of => $name,)*
            }
        }
        const KINDS: &[&str] = &[$($name),*];
    };
}

kinds! {
    Obj::Text(..) => "Text",
    Obj::Pattern(_) => "Pattern",
    Obj::Matcher(_) => "Matcher",
    Obj::Iter(_) => "Iter",
    Obj::Stream(_) => "Stream",
    Obj::Builder(..) => "Builder",
    Obj::Optional(..) => "Optional",
    Obj::Fail(..) => "Fail",
    Obj::Whole(_) => "Whole",
    Obj::Exact(_) => "Exact",
    Obj::Digits(..) => "Digits",
    Obj::Enum(..) => "Enum",
    Obj::Uuid(..) => "Uuid",
    Obj::Date(_) => "Date",
    Obj::Joiner { .. } => "Joiner",
    Obj::Tokens(..) => "Tokens",
    Obj::Number(..) => "Number",
    Obj::Dates(_) => "Dates",
    Obj::Encoder(..) => "Encoder",
    Obj::Decoder(..) => "Decoder",
    Obj::Collector(_) => "Collector",
    Obj::Stats(_) => "Stats",
    Obj::Object => "Object",
    Obj::Bits(..) => "Bits",
    Obj::Vector(..) => "Vector",
    Obj::Interval(..) => "Interval",
    Obj::Cidr(_) => "Cidr",
    Obj::Extractor(_) => "Extractor",
    Obj::Path(..) => "Path",
    Obj::Metadata(_) => "Metadata",
    Obj::Terms(..) => "Terms",
    Obj::Address(_) => "Address",
    Obj::Version(_) => "Version",
}

/// A value of each kind; without a script: where such values are made, which hold no others.
const OBJECTS: [(&str, &str); 33] = [
    ("Text", "new StringBuilder('ab')"),
    ("Pattern", "/a+/"),
    ("Matcher", "/a+/.matcher('aab')"),
    ("Iter", "[1, 2].iterator()"),
    ("Stream", "[1, 2].stream()"),
    ("Builder", "Stream.builder()"),
    ("Optional", "Optional.of(1)"),
    ("Fail", "new IllegalArgumentException('x')"),
    ("Whole", "new BigInteger('12345678901234567890123')"),
    ("Exact", "new BigDecimal('1.25')"),
    ("Digits", "MathContext.DECIMAL32"),
    ("Enum", "RoundingMode.UP"),
    ("Uuid", "new UUID(1L, 2L)"),
    ("Date", "new Date(5L)"),
    ("Joiner", "new StringJoiner(',')"),
    ("Tokens", "new StringTokenizer('a b')"),
    ("Number", "new DecimalFormat('0.0')"),
    ("Dates", "new SimpleDateFormat('yyyy')"),
    ("Encoder", "Base64.getEncoder()"),
    ("Decoder", "Base64.getDecoder()"),
    ("Collector", "Collectors.toList()"),
    ("Stats", "new IntSummaryStatistics()"),
    ("Object", ""),
    ("Bits", "new BitSet()"),
    ("Cidr", "new CIDR('10.0.0.0/8')"),
    // (by functions over the fields of a document)
    ("Extractor", ""),
    ("Vector", ""),
    ("Interval", ""),
    ("Terms", ""),
    ("Address", ""),
    ("Version", ""),
    // (by `field()` and in `ctx`)
    ("Path", ""),
    ("Metadata", ""),
];

/// How a value `x` comes into another one of each kind that holds some.
const HOLD: [(&str, &str); 36] = [
    ("list", "x = [x]"),
    ("two of a list", "x = [x, x]"),
    ("linked list", "def l = new LinkedList(); l.add(x); x = l"),
    ("queue", "def l = new ArrayDeque(); l.add(x); x = l"),
    ("map", "x = ['a': x]"),
    ("two of a map", "x = ['a': x, 'b': x]"),
    ("values", "x = ['a': x].values()"),
    ("entries", "x = ['a': x].entrySet()"),
    ("entry of a map", "x = ['a': x].entrySet().iterator().next()"),
    ("array", "def a = new def[1]; a[0] = x; x = a"),
    ("set", "def s = new HashSet(); s.add(x); x = s"),
    ("two of a set", "def s = new HashSet(); s.add([x, 1]); s.add([x, 2]); x = s"),
    ("keys", "def m = new HashMap(); m.put(x, 1); x = m.keySet()"),
    ("map in a key", "def s = new HashSet(); s.add(['a': x]); x = s"),
    ("entry, the key", "x = new AbstractMap.SimpleEntry(x, 1)"),
    ("entry, the value", "x = new AbstractMap.SimpleEntry(1, x)"),
    ("entry, both", "x = new AbstractMap.SimpleEntry(x, x)"),
    ("Optional", "x = Optional.of(x)"),
    ("Optional of a list", "x = Optional.of([x])"),
    ("list of an Optional", "x = [1, Optional.of(x)]"),
    ("Iter", "x = [x].iterator()"),
    ("Iter of values", "x = Collections.enumeration([x])"),
    ("Iter of a stream", "x = [x].stream().iterator()"),
    ("Stream", "x = Stream.of(x)"),
    ("Builder", "x = Stream.builder().add(x)"),
    ("Collector", "x = Collectors.reducing(x, (a, b) -> a)"),
    ("array of a stream", "x = [x].stream().toArray()"),
    ("copy", "x = Collections.unmodifiableList([x])"),
    ("copies", "x = Collections.nCopies(3, x)"),
    ("isEqual", "Predicate w = Predicate.isEqual(x); x = w"),
    ("lambda", "def o = x; Supplier w = sup(() -> o); x = w"),
    ("reference", "def o = x; Supplier w = sup(o::toString); x = w"),
    ("group", "def o = x; x = [1].stream().collect(Collectors.groupingBy(k -> 1, Collectors.mapping(k -> o, Collectors.toList())))"),
    ("groups", "def o = x; x = [1].groupBy(k -> 1); x[1][0] = o"),
    ("split", "x = [x].split(k -> true)"),
    ("map of a key", "def m = new TreeMap(); m.put('a', x); x = m.firstEntry()"),
];

/// How a function `f` is made of another, what the first one is, and how it is called.
const FUNCTIONS: [(&str, &str, &str, &str); 24] = [
    (
        "reversed",
        "Comparator f = Comparator.naturalOrder()",
        "f = f.reversed()",
        "f.compare(1, 2)",
    ),
    (
        "reverseOrder",
        "Comparator f = Comparator.naturalOrder()",
        "f = Collections.reverseOrder(f)",
        "f.compare(1, 2)",
    ),
    (
        "thenComparing",
        "Comparator f = Comparator.naturalOrder()",
        "f = f.thenComparing(f)",
        "f.compare(1, 1)",
    ),
    (
        "thenComparing, last",
        "Comparator f = Comparator.naturalOrder()",
        "f = Comparator.naturalOrder().thenComparing(f)",
        "f.compare(1, 1)",
    ),
    (
        "comparing",
        "Comparator f = Comparator.naturalOrder()",
        "f = Comparator.comparing(a -> a, f)",
        "f.compare(1, 2)",
    ),
    (
        "nullsFirst",
        "Comparator f = Comparator.naturalOrder()",
        "f = Comparator.nullsFirst(f)",
        "f.compare(1, 2)",
    ),
    (
        "comparingByKey",
        "Comparator f = Comparator.naturalOrder()",
        "f = Map.Entry.comparingByKey(f)",
        "f.compare(e, e)",
    ),
    (
        "comparingByValue",
        "Comparator f = Comparator.naturalOrder()",
        "f = Map.Entry.comparingByValue(f)",
        "f.compare(e, e)",
    ),
    (
        "minBy",
        "BinaryOperator f = BinaryOperator.minBy(Comparator.naturalOrder())",
        "BinaryOperator g = f; f = BinaryOperator.minBy((a, b) -> g.apply(a, b))",
        "f.apply(1, 2)",
    ),
    ("negate", "Predicate f = pre(a -> true)", "f = f.negate()", "f.test(1)"),
    ("and", "Predicate f = pre(a -> true)", "f = f.and(f)", "f.test(1)"),
    (
        "and, last",
        "Predicate f = pre(a -> true)",
        "Predicate g = pre(a -> true); f = g.and(f)",
        "f.test(1)",
    ),
    ("or", "Predicate f = pre(a -> false)", "f = f.or(f)", "f.test(1)"),
    (
        "isEqual",
        "Predicate f = pre(a -> false)",
        "f = Predicate.isEqual(f)",
        "f.test(f)",
    ),
    ("andThen", "Function f = fun(a -> a)", "f = f.andThen(f)", "f.apply(1)"),
    (
        "andThen, last",
        "Function f = fun(a -> a)",
        "Function g = fun(a -> a); f = g.andThen(f)",
        "f.apply(1)",
    ),
    ("compose", "Function f = fun(a -> a)", "f = f.compose(f)", "f.apply(1)"),
    (
        "andThen of a consumer",
        "Consumer f = con(a -> a.hashCode())",
        "f = f.andThen(f)",
        "f.accept(1)",
    ),
    (
        "lambda",
        "Function f = fun(a -> a)",
        "Function g = f; f = fun(a -> g.apply(a))",
        "f.apply(1)",
    ),
    (
        "reference",
        "Function f = fun(a -> a)",
        "Function g = f; f = fun(g::apply)",
        "f.apply(1)",
    ),
    (
        "collector",
        "Collector f = Collectors.toList()",
        "f = Collectors.mapping(a -> a, f)",
        "[1].stream().collect(f)",
    ),
    (
        "collectingAndThen",
        "Collector f = Collectors.toList()",
        "f = Collectors.collectingAndThen(f, a -> a)",
        "[1].stream().collect(f)",
    ),
    (
        "groupingBy",
        "Collector f = Collectors.toList()",
        "f = Collectors.groupingBy(a -> a, f)",
        "[1].stream().collect(f)",
    ),
    (
        "partitioningBy",
        "Collector f = Collectors.toList()",
        "f = Collectors.partitioningBy(a -> true, f)",
        "[1].stream().collect(f)",
    ),
];

/// (a function is written only where it is given to another one)
const GIVEN: &str = "Supplier sup(Supplier f) { return f } Function fun(Function f) { return f } \
    Predicate pre(Predicate f) { return f } Consumer con(Consumer f) { return f } ";

/// Runs a script on a thread like those of the server. A stack that ends would end the tests. All it made is gone after
/// it, whether it had an answer or not.
fn tell(src: &str) -> Result<J, String> {
    let s = format!("{GIVEN}{src}");
    let t = rdb_common::thread::spawn(move || {
        let p = tried(&s).unwrap_or_else(|e| panic!("{}: {s}", said(&e)));
        let before = ALIVE.get();
        let out = p.run(vec![]);
        let out = out.map(|v| v.to_json()).map_err(|e| said(&e));
        assert_eq!(ALIVE.get(), before, "something is left of: {s}");
        out
    });
    t.join().unwrap_or_else(|_| panic!("{src}"))
}

#[test]
fn every_kind_of_object_says_what_it_holds() {
    let sorted = |mut l: Vec<&'static str>| {
        l.sort_unstable();
        l
    };
    assert_eq!(sorted(KINDS.to_vec()), sorted(OBJECTS.iter().map(|o| o.0).collect()));
    for (name, src) in OBJECTS.iter().filter(|o| !o.1.is_empty()) {
        let v = tried(&format!("return {src}"))
            .and_then(|p| p.run_any(vec![]))
            .unwrap_or_else(|e| panic!("{name}: {}", said(&e)));
        let V::Obj(o) = &v else { panic!("{name}: {v:?}") };
        assert_eq!(kind(&o.borrow()), *name);
        assert_eq!(v.is_container(), o.borrow().holds());
        let mut n = 0;
        o.borrow().inner(&mut |_| n += 1);
        assert!(n == 0 || o.borrow().holds(), "{name}");
        let text = v.text().unwrap_or_else(|e| panic!("{name}: {}", said(&e)));
        assert!(text.len() <= o.borrow().long(), "{name}: {text}");
        // (in a list it is written as it is alone, and equal to itself)
        for (src, want) in [
            (
                format!("def x = {src}; return [x].toString() == '[' + x + ']'"),
                json!(true),
            ),
            (format!("def x = {src}; return x == x && [x] == [x]"), json!(true)),
            (
                format!("def x = {src}; return x.hashCode() == x.hashCode()"),
                json!(true),
            ),
        ] {
            assert_eq!(tell(&src), Ok(want), "{src}");
        }
    }
}

/// What is done to a value `x`, and to another `y` that is like it.
const DONE: [&str; 14] = [
    "return x",
    "return [x]",
    "return x.toString().length()",
    "return ('' + x).length()",
    "return String.valueOf(x).length()",
    "return x.hashCode()",
    "Object[] all = new Object[2]; all[0] = x; all[1] = y; return Objects.hash(all)",
    "return x == y",
    "return x.equals(y)",
    "return [x].contains(y)",
    "return [x] == [y]",
    "def s = new HashSet(); s.add(x); s.add(y); return s.size()",
    "def m = new HashMap(); m.put(x, 1); return m.containsKey(y)",
    "return [x, y].stream().sorted().count()",
];

#[test]
fn what_holds_another_may_be_as_deep_as_a_script_makes_it() {
    for (name, hold) in HOLD {
        for n in [5, 900, 20_000] {
            for done in DONE {
                let made = |x: &str| {
                    format!("def {x} = 1; for (int i = 0; i < {n}; i++) {{ {} }}", {
                        // (each with names of its own)
                        let mut h = hold.replace("x = ", &format!("{x} = "));
                        for (a, b) in [
                            ("[x", "[X"),
                            ("(x", "(X"),
                            ("x]", "X]"),
                            ("x)", "X)"),
                            (": x", ": X"),
                            ("= x;", "= X;"),
                            (" x)", " X)"),
                            ("x[1]", "X[1]"),
                        ] {
                            h = h.replace(a, b);
                        }
                        h.replace('X', x)
                    })
                };
                let src = format!("{} {} {done}", made("x"), made("y"));
                let out = tell(&src);
                if n == 5 {
                    if let Err(e) = out {
                        let fine = ["unknown value", "as the key of", "cannot be cast", "not found"];
                        assert!(fine.iter().any(|f| e.contains(f)), "{name}: {src}: {e}");
                    }
                }
            }
        }
    }
}

#[test]
fn functions_of_functions_may_be_as_deep_as_a_script_makes_them() {
    for (name, first, more, call) in FUNCTIONS {
        for n in [3, 100, 100_000] {
            // (an entry in an entry, as deep as the comparators)
            let e = "def e = 1; for (int i = 0; i < N; i++) { e = new AbstractMap.SimpleEntry(e, e) }"
                .replace('N', &n.to_string());
            let call = match call.contains("accept") {
                true => format!("{call}; return 1"),
                false => format!("return {call}"),
            };
            let src = format!("{first}; {e} for (int i = 0; i < {n}; i++) {{ {more} }} {call}");
            let out = tell(&src);
            // (`f.and(f)` calls it twice, and that one twice)
            if n == 3 {
                assert!(out.is_ok(), "{name}: {out:?}");
            }
            if n > 100 && name != "isEqual" {
                let e = out.expect_err(name);
                assert!(
                    e.contains("stack_overflow_error") || e.contains("maximum number"),
                    "{name}: {e}"
                );
            }
        }
    }
}

/// Every way a value comes into one that is there already, where it would hold itself: straight, in a list, and in a
/// function.
#[test]
fn nothing_holds_itself() {
    let into: Vec<(&str, &str, &str)> = vec![
        ("list", "def c = []", "c.add(X)"),
        ("list", "def c = []", "c.add(0, X)"),
        ("list", "def c = [1]", "c.set(0, X)"),
        ("list", "def c = [1]", "c[0] = X"),
        ("list", "def c = []", "c.addAll([X])"),
        ("list", "def c = [1]", "c.addAll(0, [X])"),
        ("list", "def c = [1]", "def z = X; c.replaceAll(i -> z)"),
        ("list", "def c = []", "Collections.addAll(c, new def[] {X})"),
        ("list", "def c = [1]", "Collections.fill(c, X)"),
        ("list", "def c = [1]", "Collections.replaceAll(c, 1, X)"),
        ("list", "def c = [1]", "Collections.copy(c, [X])"),
        ("list", "def c = [1]", "def i = c.listIterator(); i.next(); i.set(X)"),
        ("list", "def c = [1]", "c.listIterator().add(X)"),
        ("list", "def c = []", "def z = X; [1].collect(c, i -> z)"),
        ("list", "def c = []", "def z = X; ['a': 1].collect(c, (k, v) -> z)"),
        (
            "list",
            "def c = []",
            "def z = X; [z].stream().collect(Collectors.toCollection(() -> c))",
        ),
        ("linked", "def c = new LinkedList()", "c.addFirst(X)"),
        ("linked", "def c = new LinkedList()", "c.addLast(X)"),
        ("linked", "def c = new LinkedList()", "c.push(X)"),
        ("linked", "def c = new LinkedList()", "c.offer(X)"),
        ("deque", "def c = new ArrayDeque()", "c.offerFirst(X)"),
        ("deque", "def c = new ArrayDeque()", "c.offerLast(X)"),
        ("vector", "def c = new Vector()", "c.addElement(X)"),
        ("vector", "def c = new Vector(); c.add(1)", "c.insertElementAt(X, 0)"),
        ("vector", "def c = new Vector(); c.add(1)", "c.setElementAt(X, 0)"),
        ("stack", "def c = new Stack()", "c.push(X)"),
        ("heap", "def c = new PriorityQueue()", "c.add(X)"),
        (
            "heap",
            "def h = []; def c = new PriorityQueue((a, b) -> h.size())",
            "h.add(X)",
        ),
        (
            "heap",
            "def h = [1]; def c = new PriorityQueue((a, b) -> h.size())",
            "h[0] = X",
        ),
        ("array", "def c = new def[1]", "c[0] = X"),
        (
            "array",
            "def c = new def[1]",
            "System.arraycopy(new def[] {X}, 0, c, 0, 1)",
        ),
        (
            "array",
            "def c = new def[1]",
            "def v = new Vector(); v.add(X); v.copyInto(c)",
        ),
        ("array", "def c = new def[1]", "def z = X; [z].stream().toArray(n -> c)"),
        ("map", "def c = [:]", "c.put('a', X)"),
        ("map", "def c = [:]", "c.a = X"),
        ("map", "def c = [:]", "c['a'] = X"),
        ("map", "def c = [:]", "c.putAll(['a': X])"),
        ("map", "def c = [:]", "c.putIfAbsent('a', X)"),
        ("map", "def c = ['a': 1]", "c.replace('a', X)"),
        ("map", "def c = ['a': 1]", "c.replace('a', 1, X)"),
        ("map", "def c = ['a': 1]", "def z = X; c.replaceAll((k, v) -> z)"),
        ("map", "def c = [:]", "def z = X; c.computeIfAbsent('a', k -> z)"),
        (
            "map",
            "def c = ['a': 1]",
            "def z = X; c.computeIfPresent('a', (k, v) -> z)",
        ),
        ("map", "def c = [:]", "def z = X; c.compute('a', (k, v) -> z)"),
        ("map", "def c = [:]", "c.merge('a', X, (a, b) -> a)"),
        ("map", "def c = ['a': 1]", "c.entrySet().iterator().next().setValue(X)"),
        (
            "map",
            "def c = ['a': 1]",
            "for (def e : c.entrySet()) { e.setValue(X) } def z = 1",
        ),
        (
            "map",
            "def c = [:]",
            "def z = X; [z].stream().collect(Collectors.groupingBy(i -> 1, () -> c, Collectors.toList()))",
        ),
        (
            "map",
            "def c = [:]",
            "def z = X; [z].stream().collect(Collectors.toMap(i -> 1, i -> i, (a, b) -> a, () -> c))",
        ),
        ("tree", "def c = new TreeMap()", "c.put('a', X)"),
        ("entry", "def c = new AbstractMap.SimpleEntry(1, 2)", "c.setValue(X)"),
        ("builder", "def c = Stream.builder()", "c.add(X)"),
        ("builder", "def c = Stream.builder()", "c.accept(X)"),
        (
            "iterator",
            "def h = [1]; def c = h.stream().map(i -> h[0]).iterator()",
            "h[0] = X; c.hasNext()",
        ),
        (
            "iterator",
            "def h = [1]; def c = h.stream().flatMap(i -> h.stream()).iterator()",
            "h[0] = X; c.hasNext()",
        ),
        ("optional", "def h = [1]; def c = Optional.of(h)", "h[0] = X"),
        ("function", "def h = [1]; Supplier c = sup(() -> h)", "h[0] = X"),
        ("function", "def h = [1]; Supplier c = sup(h::size)", "h[0] = X"),
        ("function", "def h = [1]; def c = Predicate.isEqual(h)", "h[0] = X"),
        (
            "collector",
            "def h = [1]; def c = Collectors.reducing(h, (a, b) -> a)",
            "h[0] = X",
        ),
        ("view", "def h = ['a': 1]; def c = h.values()", "h.a = X"),
    ];
    for (name, first, put) in into {
        for x in [
            "c",
            "[c]",
            "['k': c]",
            "Optional.of(c)",
            "new AbstractMap.SimpleEntry(1, c)",
            "[c].iterator()",
            "[c].stream()",
            "Stream.builder().add(c)",
            "Predicate.isEqual(c)",
            "Collectors.reducing(c, (a, b) -> a)",
            "Collections.unmodifiableList([c])",
        ] {
            let src = format!("{first}; {}; return 1", put.replace('X', x));
            // (`tell` looks whether anything is left of it)
            if let Err(e) = tell(&src) {
                let of_the_script = ["array_store", "null_pointer"].iter().any(|w| e.contains(w));
                assert!(!of_the_script, "{name}: {src}: {e}");
            }
        }
        // a function that has it
        let src = format!(
            "{first}; Supplier w = sup(() -> c); {}; return 1",
            put.replace('X', "w")
        );
        drop(tell(&src));
    }
}

/// A set, a queue, a builder and the like asked about themselves, or changed while they are gone over: an error or an
/// answer, never a panic.
#[test]
fn a_value_may_be_told_of_itself() {
    let all = [
        "new HashSet()",
        "new TreeSet()",
        "[]",
        "new LinkedList()",
        "new ArrayDeque()",
        "new PriorityQueue()",
        "new Vector()",
        "new Stack()",
        "[:]",
        "new TreeMap()",
        "['a': 1].keySet()",
        "['a': 1].values()",
        "['a': 1].entrySet()",
        "new AbstractMap.SimpleEntry(1, 2)",
        "new def[1]",
        "Optional.of(1)",
        "[1].iterator()",
        "[1].stream()",
        "Stream.builder()",
        "new StringBuilder('a')",
        "new StringJoiner(',')",
        "new BitSet()",
        "new IntSummaryStatistics()",
        "Collectors.toList()",
        "/a/.matcher('a')",
        "/a/",
        "new BigInteger('1')",
        "new BigDecimal('1')",
        "new Date(1L)",
        "new StringTokenizer('a b')",
    ];
    let one = [
        "add",
        "addAll",
        "remove",
        "removeAll",
        "retainAll",
        "contains",
        "containsAll",
        "equals",
        "indexOf",
        "lastIndexOf",
        "offer",
        "push",
        "addFirst",
        "addLast",
        "put",
        "putAll",
        "containsKey",
        "containsValue",
        "get",
        "setValue",
        "orElse",
        "accept",
        "combine",
        "merge",
        "append",
        "and",
        "or",
        "xor",
        "andNot",
        "intersects",
        "compareTo",
        "removeFirstOccurrence",
        "removeLastOccurrence",
        "addElement",
        "removeElement",
        "copyInto",
        "collect",
        "nextToken",
        "search",
        "headSet",
        "tailSet",
        "floor",
        "ceiling",
        "join",
        "getByPath",
        "matcher",
    ];
    let two = [
        "put",
        "remove",
        "replace",
        "putIfAbsent",
        "getOrDefault",
        "set",
        "add",
        "insert",
        "insertElementAt",
        "setElementAt",
        "subSet",
        "addAll",
    ];
    for v in all {
        for m in one {
            for x in ["x", "[x]"] {
                drop(tell(&format!("def x = {v}; return x.{m}({x})")));
            }
        }
        for m in two {
            for (a, b) in [("x", "x"), ("0", "x"), ("x", "0")] {
                drop(tell(&format!("def x = {v}; return x.{m}({a}, {b})")));
            }
        }
        for s in [
            "x += x; return x",
            "for (def y : x) { x.add(1) } return x",
            "for (def y : x) { x.remove(y) } return x",
            "for (def y : x) { x.clear() } return x",
            "x.forEach(y -> x.add(y)); return x",
            "x.removeIf(y -> x.add(2)); return x",
            "x.sort((a, b) -> x.size()); return x",
            "return x.map(y -> x)",
            "x[x] = x; return x",
        ] {
            drop(tell(&format!("def x = {v}; {s}")));
        }
    }
}

/// A function given to a map, list or set may change it before it returns, or ask for all of it: an error or an answer,
/// never a panic.
#[test]
fn what_is_given_a_function_may_be_changed_by_it() {
    let made = [
        "def m = new HashMap(); for (int i = 0; i < 9; i++) { m.put(i, i) }",
        "def m = new LinkedHashMap(); for (int i = 0; i < 9; i++) { m.put(i, i) }",
        "def m = new TreeMap(); for (int i = 0; i < 9; i++) { m.put(i, i) }",
    ];
    let asked = [
        "m.computeIfAbsent(99, k -> DO)",
        "m.computeIfPresent(1, (k, v) -> DO)",
        "m.compute(1, (k, v) -> DO)",
        "m.merge(1, 2, (k, v) -> DO)",
        "m.replaceAll((k, v) -> DO)",
        "m.forEach((k, v) -> DO)",
        "m.keySet().removeIf(k -> DO != null)",
        "m.values().removeIf(k -> DO != null)",
        "m.entrySet().removeIf(k -> DO != null)",
        "m.entrySet().stream().map(e -> DO).collect(Collectors.toList())",
        "m.keySet().stream().sorted((a, b) -> DO == null ? 0 : 1).collect(Collectors.toList())",
        "m.collect((k, v) -> DO)",
        "m.findAll((k, v) -> DO != null)",
        "m.groupBy((k, v) -> DO)",
        "m.each((k, v) -> DO)",
        "l.replaceAll(k -> DO)",
        "l.sort((a, b) -> DO == null ? 0 : 1)",
        "l.removeIf(k -> DO != null)",
        "l.forEach(k -> DO)",
        "l.stream().map(k -> DO).collect(Collectors.toList())",
        "l.collect(k -> DO)",
        "s.removeIf(k -> DO != null)",
        "s.forEach(k -> DO)",
        "s.stream().map(k -> DO).collect(Collectors.toSet())",
        "new TreeMap(m).forEach((k, v) -> DO)",
    ];
    let done = [
        "m.clear()",
        "m.remove(1)",
        "m.put(77, m)",
        "m.hashCode()",
        "m.keySet().iterator().next()",
        "m.entrySet().iterator().next().setValue(5)",
        "m.replaceAll((x, y) -> 1)",
        "l.clear()",
        "l.add(5)",
        "l.sort(null)",
        "l.remove(0)",
        "s.clear()",
        "s.add(m.size() + 50)",
        "s.remove(1)",
    ];
    for m in made {
        for a in asked {
            for d in done {
                let src = format!(
                    "Object act(def m, def l, def s) {{ {d}; return 1 }} {m} def l = new ArrayList(m.values()); \
                     def s = new TreeSet(m.keySet()); {}; return m.size() + l.size() + s.size()",
                    a.replace("DO", "act(m, l, s)")
                );
                drop(tell(&src));
            }
        }
    }
}
