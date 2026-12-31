# rquickjs-sys 0.15.0, changed

The binding of QuickJS-ng that [rquickjs](https://github.com/DelSkayn/rquickjs) 0.15.0 uses (MIT), without its
files for WebAssembly, its tests and the bindings of platforms ryntar is not built for.

QuickJS calls the interrupt handler from the instructions of a program and from some of its built-in functions. Others
ran to their end whatever the clock said: `[].concat({length: 2**53 - 1, [Symbol.isConcatSpreadable]: true})`,
`new Set(longEmptyArray)`, a search for one long string in another, comparisons of long strings, arithmetic with large
BigInts, filling a typed array of a claimed length, reading a regular expression with a class of many members,
`normalize` of a long run of marks. `ryntar.patch` makes them poll, or bring the next poll nearer by the work they do;
marks are sorted by counting.
