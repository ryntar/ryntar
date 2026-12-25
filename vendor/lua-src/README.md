# lua-src 550.0.0, changed

The sources of Lua 5.1.5 that [mlua](https://github.com/mlua-rs/mlua) builds (MIT), without those of the other versions
and the tests.

Lua 5.1 gets no releases any more. `ryntar.patch` has the fixes that were made for it since: CVE-2025-49844 (the name of
a chunk was freed while the chunk was read), CVE-2025-46817 (`unpack` of a very long range), CVE-2025-46819 (the length
of a long string's delimiter).

And its built-in functions look at the clock: the count hook runs after a number of instructions, and
`string.find(('a'):rep(5000), ('.-'):rep(6) .. 'b')` is one. `luaD_work` calls the hook from the loops of patterns,
searches, sorts, and copies of long strings.
