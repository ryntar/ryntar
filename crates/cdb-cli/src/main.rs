//! `coredb` — запуск ядра и служебные команды.
use cdb_common::config::{self, Config};
use cdb_common::log::{Level, Module};
use cdb_common::metrics::METRICS;
use cdb_common::{log, Error, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

mod hw;
mod tools;

// Аллокатор выбран по бенчмарку (docs/adr/0007): mimalloc; отключается сборкой без feature `mimalloc`.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn usage() -> String {
    let mut s = String::from(
        "coredb <команда> [--config файл.toml] [опции]\n\nКоманды:\n  config   вывести итоговую конфигурацию (TOML)\n  serve    запустить узел и ждать SIGTERM/SIGINT\n  gen      сгенерировать и загрузить тестовую таблицу: --table T --rows N --doubles K [--shards S] [--batch-rows B] [--loaders L] [--compact]\n  compact  слить сегменты таблицы: --table T\n  bench    сквозные замеры на таблице: --table T [--iters N] [--cold-iters N]\n  help     эта справка\n\nОпции (флаг --имя, переменная COREDB_ИМЯ, ключ TOML):\n",
    );
    for (k, d, h) in config::OPTIONS {
        s.push_str(&format!(
            "  --{:<26} {h} [по умолчанию: {}]\n",
            k.replace('_', "-"),
            if d.is_empty() { "—" } else { d }
        ));
    }
    s
}

fn write_metrics(cfg: &Config) {
    if let Some(p) = &cfg.metrics_path {
        let mut out = String::new();
        METRICS.render_prometheus(&mut out);
        let tmp = p.with_extension("tmp");
        if std::fs::write(&tmp, out)
            .and_then(|_| std::fs::rename(&tmp, p))
            .is_err()
        {
            log!(Module::Core, Level::Warn, "не удалось записать метрики"; path = &p.display().to_string());
        }
    }
}

fn serve(cli: &config::Cli, env: &[(String, String)], mut cfg: Config) -> Result<()> {
    use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM, SIGUSR2};
    let started = std::time::Instant::now();
    std::fs::create_dir_all(&cfg.data_dir)
        .map_err(|e| Error::io(format!("создание каталога данных {}", cfg.data_dir.display()), e))?;
    METRICS.memory_limit_bytes.set(cfg.memory_limit as i64);
    let (stop, reload, dump) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    for (sig, flag) in [(SIGTERM, &stop), (SIGINT, &stop), (SIGHUP, &reload), (SIGUSR2, &dump)] {
        signal_hook::flag::register(sig, flag.clone()).map_err(|e| Error::io("регистрация обработчика сигнала", e))?;
    }
    log!(Module::Core, Level::Info, "узел запущен";
        data_dir = &cfg.data_dir.display().to_string(), threads = cfg.threads,
        memory_limit = cfg.memory_limit, role = cfg.node_role.as_str(),
        startup_ms = started.elapsed().as_secs_f64() * 1e3);
    while !stop.load(Ordering::Relaxed) {
        std::thread::sleep(std::time::Duration::from_millis(50));
        if reload.swap(false, Ordering::Relaxed) {
            match Config::load(cli, env) {
                Ok(c) => {
                    c.apply_logging();
                    cfg = c;
                    log!(
                        Module::Config,
                        Level::Info,
                        "конфигурация перечитана (уровни логов применены)"
                    );
                }
                Err(e) => {
                    log!(Module::Config, Level::Error, "ошибка перечитывания конфигурации"; error = &e.to_string())
                }
            }
        }
        if dump.swap(false, Ordering::Relaxed) {
            write_metrics(&cfg);
        }
    }
    log!(Module::Core, Level::Info, "получен сигнал завершения, останавливаемся");
    write_metrics(&cfg);
    log!(Module::Core, Level::Info, "узел остановлен");
    Ok(())
}

fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let env: Vec<(String, String)> = std::env::vars().collect();
    let cli = config::parse_cli(&args)?;
    let cmd = cli.command.clone().unwrap_or_else(|| "help".into());
    if cmd == "help" || cli.rest.iter().any(|a| a == "--help") {
        print!("{}", usage());
        return Ok(());
    }
    let cfg = Config::load(&cli, &env)?;
    cfg.apply_logging();
    match cmd.as_str() {
        "config" => {
            print!("{}", cfg.to_toml());
            Ok(())
        }
        "serve" => serve(&cli, &env, cfg),
        "gen" => tools::gen(&cfg, &tools::Flags(cli.rest.clone())),
        "bench" => tools::bench(&cfg, &tools::Flags(cli.rest.clone())),
        "export" => tools::export(&cfg, &tools::Flags(cli.rest.clone())),
        "e2e" => tools::e2e(&cfg, &tools::Flags(cli.rest.clone())),
        "hwprobe" => hw::probe(&cfg.data_dir),
        "compact" => tools::compact(&cfg, &tools::Flags(cli.rest.clone())),
        other => Err(Error::InvalidArgument(format!(
            "неизвестная команда '{other}'; см. coredb help"
        ))),
    }
}

fn main() {
    if let Err(e) = run() {
        eprintln!("ошибка: {e}");
        std::process::exit(2);
    }
}
