//! `ryntar` — node launcher and utility commands.
use rdb_common::config::{self, Config};
use rdb_common::log::{Level, Module};
use rdb_common::metrics::{METRICS, TABLES};
use rdb_common::{log, Error, Result};
use std::ffi::OsString;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

mod hw;
mod tools;

// Allocator chosen by benchmark (docs/adr/0007): mimalloc; disabled by building without the `mimalloc` feature.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// A flag of a command: its name, what stands for its value (empty: it has none), what it says.
type Flag = (&'static str, &'static str, &'static str);

/// The commands, what they do, and every flag they take.
const COMMANDS: &[(&str, &str, &[Flag])] = &[
    ("config", "print the effective configuration (TOML)", &[]),
    (
        "serve",
        "hold a node without a network interface until SIGTERM/SIGINT (the server is ryntar-server)",
        &[],
    ),
    (
        "gen",
        "generate and load a test table",
        &[
            ("table", "T", "name of the table [default: bench]"),
            ("rows", "N", "rows [default: 1000000]"),
            ("doubles", "K", "columns of floating point numbers, 1 to 10000 [default: 30]"),
            ("shards", "S", "shards [default: --default-shards]"),
            (
                "batch-rows",
                "B",
                "rows of a batch [default: 500000, 20000 with more than 500 doubles, fewer where --ingest-memory is small]",
            ),
            ("loaders", "L", "threads that load, 1 to 256 [default: 2]"),
            ("compact", "", "merge the segments afterwards"),
        ],
    ),
    (
        "compact",
        "merge the segments of a table",
        &[("table", "T", "name of the table [default: bench]")],
    ),
    (
        "bench",
        "end-to-end measurements on a table",
        &[
            ("table", "T", "name of the table [default: bench]"),
            ("iters", "N", "queries of a warm scenario [default: 2000]"),
            ("cold-iters", "N", "queries of a cold scenario, 0: none [default: 100]"),
            ("params", "N", "different sets of parameters of a warm scenario [default: 200]"),
            ("conc-secs", "N", "seconds with --threads clients at once [default: 2]"),
            ("only", "TEXT", "only the scenarios with this in their names"),
            ("result-cache", "N", "results the table keeps [default: 0]"),
            ("json", "FILE", "write the numbers to this file too"),
        ],
    ),
    (
        "export",
        "print generated test data as CSV",
        &[
            ("rows", "N", "rows [default: 1000000]"),
            ("doubles", "K", "columns of floating point numbers, 1 to 10000 [default: 30]"),
            ("header", "", "the names of the columns first"),
        ],
    ),
    (
        "e2e",
        "load a new table, publish it and query it, in one process",
        &[
            ("table", "T", "name of the table [default: e2e]"),
            ("rows", "N", "rows [default: 2000000]"),
            ("doubles", "K", "columns of floating point numbers, 1 to 10000 [default: 30]"),
            ("batch-rows", "B", "rows of a batch [default: as of gen]"),
        ],
    ),
    (
        "hwprobe",
        "measure hardware (writes 1 GiB into data_dir, takes up to 5/8 of memory_limit)",
        &[],
    ),
];

fn usage() -> String {
    let mut s = String::from("ryntar <command> [--config file.toml] [options]\n\nCommands:\n");
    let mut line = |indent: usize, name: &str, what: &str| {
        s.push_str(&format!("{:indent$}{name:<width$} {what}\n", "", width = 30 - indent));
    };
    for (name, what, flags) in COMMANDS {
        line(2, name, what);
        for (flag, value, what) in *flags {
            line(6, format!("--{flag} {value}").trim_end(), what);
        }
    }
    line(2, "help, --help, -h", "this help");
    line(2, "--version", "the version");
    s.push_str("\nOptions (flag --name, variable RYNTAR_NAME, TOML key):\n");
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
    rdb_common::dirs::make(&cfg.data_dir, true, Some(0o700))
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
        memory_limit = cfg.memory_limit,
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

/// Names with their values.
type Pairs = Vec<(String, String)>;

/// The arguments and the variables as text. A variable in another encoding is none of ours, and is passed over.
fn of_process(args: impl Iterator<Item = OsString>) -> Result<(Vec<String>, Pairs)> {
    let args = args
        .map(|a| {
            a.into_string()
                .map_err(|a| Error::invalid(format!("the argument {a:?} is not UTF-8")))
        })
        .collect::<Result<_>>()?;
    let env = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect();
    Ok((args, env))
}

fn run(args: impl Iterator<Item = OsString>) -> Result<()> {
    let (args, env) = of_process(args)?;
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print!("{}", usage());
        return Ok(());
    }
    if args.iter().any(|a| a == "--version") {
        println!("ryntar {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    let cli = config::parse_cli(&args)?;
    let cmd = cli.command.clone().unwrap_or_else(|| "help".into());
    if cmd == "help" {
        print!("{}", usage());
        return Ok(());
    }
    let Some((_, _, known)) = COMMANDS.iter().find(|c| c.0 == cmd) else {
        return Err(Error::InvalidArgument(format!(
            "unknown command '{cmd}'; see ryntar help"
        )));
    };
    let cfg = Config::load(&cli, &env)?;
    cfg.apply_logging();
    let names = |valued: bool| -> Vec<&str> {
        let of_kind = known.iter().filter(|f| f.1.is_empty() != valued);
        of_kind.map(|f| f.0).collect()
    };
    let (valued, switches) = (names(true), names(false));
    let flags = tools::Flags::parse(&cli.rest, &valued, &switches)?;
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
        "hwprobe" => hw::probe(&cfg),
        _ => tools::compact(&cfg, &flags),
    }
}

fn main() {
    if let Err(e) = run(std::env::args_os().skip(1)) {
        eprintln!("error: {e}");
        std::process::exit(2);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::ffi::OsStringExt;

    #[test]
    fn what_is_not_utf8_is_told_and_not_a_panic() {
        let bad = |b: &[u8]| OsString::from_vec(b.to_vec());
        let e = run([OsString::from("config"), bad(b"--data-dir=/x\xff")].into_iter()).unwrap_err();
        assert!(e.to_string().contains("is not UTF-8"), "{e}");
        std::env::set_var("RYNTAR_TEST_OF_ANOTHER", bad(b"\xff"));
        for a in ["help", "-h", "--version"] {
            run([OsString::from(a)].into_iter()).expect(a);
        }
    }

    #[test]
    fn the_help_has_every_flag() {
        let help = usage();
        for (name, _, flags) in COMMANDS {
            assert!(help.contains(&format!("\n  {name} ")), "{name}");
            for (f, ..) in *flags {
                assert!(help.contains(&format!("      --{f}")), "{name} --{f}");
            }
        }
        // (an option that is read before the command, in place of its flag)
        let options: Vec<String> = config::OPTIONS.iter().map(|o| o.0.replace('_', "-")).collect();
        for (name, _, flags) in COMMANDS {
            let taken = flags.iter().find(|f| options.iter().any(|o| o == f.0));
            assert!(taken.is_none(), "{name}: {taken:?}");
        }
    }
}
