//! `ryntar` — node launcher and utility commands.
use rdb_common::config::{self, Config};
use rdb_common::log::{Level, Module};
use rdb_common::metrics::{METRICS, TABLES};
use rdb_common::{log, Error, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

mod hw;
mod tools;

// Allocator chosen by benchmark (docs/adr/0007): mimalloc; disabled by building without the `mimalloc` feature.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn usage() -> String {
    let mut s = String::from(
        "ryntar <command> [--config file.toml] [options]\n\nCommands:\n  config   print the effective configuration (TOML)\n  serve    hold a node without a network interface until SIGTERM/SIGINT (the server is ryntar-server)\n  gen      generate and load a test table: --table T --rows N --doubles K [--shards S] [--batch-rows B] [--loaders L] [--compact]\n  compact  merge the segments of a table: --table T\n  bench    end-to-end measurements on a table: --table T [--iters N] [--cold-iters N]\n  export   print generated test data as CSV: --rows N --doubles K [--header]\n  e2e      end-to-end load and query run\n  hwprobe  measure hardware (writes 1 GiB into data_dir)\n  help     this help\n\nOptions (flag --name, variable RYNTAR_NAME, TOML key):\n",
    );
    for (k, d, h) in config::OPTIONS {
        s.push_str(&format!(
            "  --{:<26} {h} [default: {}]\n",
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
        TABLES.render_prometheus(&mut out);
        let tmp = p.with_extension("tmp");
        if std::fs::write(&tmp, out)
            .and_then(|_| std::fs::rename(&tmp, p))
            .is_err()
        {
            log!(Module::Core, Level::Warn, "failed to write metrics"; path = &p.display().to_string());
        }
    }
}

fn serve(cli: &config::Cli, env: &[(String, String)], mut cfg: Config) -> Result<()> {
    use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM, SIGUSR2};
    let started = std::time::Instant::now();
    std::fs::create_dir_all(&cfg.data_dir)
        .map_err(|e| Error::io(format!("creating data directory {}", cfg.data_dir.display()), e))?;
    METRICS.memory_limit_bytes.set(cfg.memory_limit as i64);
    let (stop, reload, dump) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    for (sig, flag) in [(SIGTERM, &stop), (SIGINT, &stop), (SIGHUP, &reload), (SIGUSR2, &dump)] {
        signal_hook::flag::register(sig, flag.clone()).map_err(|e| Error::io("registering signal handler", e))?;
    }
    log!(Module::Core, Level::Info, "node started";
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
                        "configuration reloaded (log levels applied)"
                    );
                }
                Err(e) => {
                    log!(Module::Config, Level::Error, "error reloading configuration"; error = &e.to_string())
                }
            }
        }
        if dump.swap(false, Ordering::Relaxed) {
            write_metrics(&cfg);
        }
    }
    log!(Module::Core, Level::Info, "termination signal received, shutting down");
    write_metrics(&cfg);
    log!(Module::Core, Level::Info, "node stopped");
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
    let load = ["table", "rows", "doubles", "batch-rows"];
    let (valued, switches): (Vec<&str>, &[&str]) = match cmd.as_str() {
        "gen" => (
            [&load[..], &["shards", "loaders", "max-segments"]].concat(),
            &["compact"],
        ),
        "bench" => (
            vec![
                "table",
                "iters",
                "cold-iters",
                "params",
                "conc-secs",
                "only",
                "result-cache",
                "json",
            ],
            &[],
        ),
        "export" => (vec!["rows", "doubles"], &["header"]),
        "e2e" => (load.to_vec(), &[]),
        "compact" => (vec!["table"], &[]),
        "config" | "serve" | "hwprobe" => (vec![], &[]),
        other => {
            return Err(Error::InvalidArgument(format!(
                "unknown command '{other}'; see ryntar help"
            )))
        }
    };
    let flags = tools::Flags::parse(&cli.rest, &valued, switches)?;
    match cmd.as_str() {
        "config" => {
            print!("{}", cfg.to_toml());
            Ok(())
        }
        "serve" => serve(&cli, &env, cfg),
        "gen" => tools::gen(&cfg, &flags),
        "bench" => tools::bench(&cfg, &flags),
        "export" => tools::export(&cfg, &flags),
        "e2e" => tools::e2e(&cfg, &flags),
        "hwprobe" => hw::probe(&cfg.data_dir),
        _ => tools::compact(&cfg, &flags),
    }
}

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {e}");
        std::process::exit(2);
    }
}
