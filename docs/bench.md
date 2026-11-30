# Бенчмарки

Машина: Apple Silicon (10 ядер, 16 ГБ RAM), macOS, rustc 1.100, профиль `bench` (release, thin LTO).
Все цифры получены запуском `cargo bench` / `coredb bench` в этой рабочей копии; дата — 2026-12-01.

## Этап 1 — основа (`cargo bench -p cdb-common`)

| бенчмарк | время |
|---|---|
| `log!` при выключенном уровне | 0,23 нс |
| `log!` JSON, 3 поля, запись в sink | 178 нс, 0 выделений (тест `log_noalloc`) |
| `Histogram::observe` | 2,2 нс |
| `MemoryBudget::reserve` + release | 6,8 нс |
| `hash_bytes` (17 байт) | 7,0 нс |
| старт `coredb serve` до готовности | 0,17 мс (поле `startup_ms` в логе) |
