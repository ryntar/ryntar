# ADR-0016. unsafe и SIMD

**SIMD.** Ядра (сумма, min/max, фильтр диапазона, маскированные варианты) написаны так, чтобы их векторизовал
компилятор; при старте выбирается реализация: на x86-64 — тот же код, собранный с `target_feature(avx2)` (после
`is_x86_feature_detected!`), на ARM64 NEON входит в базовый набор. Измерено на Apple Silicon: сумма 64 тыс. double —
5,8 мкс против 32,0 мкс у наивного цикла (8 независимых аккумуляторов). **Ветка AVX2 на этой машине не исполнялась** —
её проверяет CI на x86-64.

**unsafe — полный список (у каждого блока комментарий SAFETY):**

| где | зачем | тест |
|---|---|---|
| `cdb-codec/simd.rs` (только x86-64) | вызов функций с `target_feature(avx2)` | property-тест `matches_scalar` (на x86 — в CI) |
| `cdb-format/storage.rs` (3 блока) | mmap / munmap / срез по отображению | `all_backends` (режим mmap) |
| `cdb-common/sysinfo.rs` (macOS) | `sysctlbyname("hw.memsize")` | `sysinfo::sane` |
| `cdb-engine/query.rs` (Linux) | `sched_setaffinity` | `pinned_thread_pool_executes_queries` (в CI на Linux) |
| тест `log_noalloc`, бенчмарк `alloc` | считающий аллокатор, прямые вызовы `GlobalAlloc` | — |

Правило «unsafe только при измеренном выигрыше» выполнено так: mmap даёт 13% на холодном чтении (ADR-0006) и остаётся
опцией; в кодеках и bit-packing `unsafe` не понадобился (0,39 нс/значение безопасным кодом); sysctl и affinity — это
FFI без безопасной альтернативы, а не оптимизация. miri локально не запускался (нет nightly), настроен в CI.
