//! Конфигурация: флаги CLI → переменные окружения (`COREDB_*`) → файл TOML → значения по умолчанию.
use crate::log::{Format, Level, Module};
use crate::{sysinfo, Error, Result};
use std::collections::BTreeMap;
use std::fmt::Write;
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None = 0,
    Lz4 = 1,
    Zstd = 2,
}
impl Compression {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "none" => Self::None,
            "lz4" => Self::Lz4,
            "zstd" => Self::Zstd,
            _ => return None,
        })
    }
    pub fn as_str(self) -> &'static str {
        ["none", "lz4", "zstd"][self as usize]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeRole {
    All,
    Data,
    Query,
    Ingest,
}
impl NodeRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Data => "data",
            Self::Query => "query",
            Self::Ingest => "ingest",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoMode {
    Pread,
    Mmap,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub data_dir: PathBuf,
    /// Общий лимит памяти, байты (после разбора «75%» / «8GB»).
    pub memory_limit: usize,
    pub threads: usize,
    pub block_cache_size: usize,
    pub query_memory: usize,
    pub ingest_memory: usize,
    pub default_shards: u32,
    pub default_replicas: u32,
    pub compression: Compression,
    pub block_rows: u32,
    pub log_level: Level,
    pub log_format: Format,
    pub log_modules: Vec<(Module, Level)>,
    pub node_role: NodeRole,
    pub slow_query_ms: u64,
    pub io_mode: IoMode,
    pub pin_threads: bool,
    pub merge_threads: usize,
    pub merge_max_bytes_per_sec: u64,
    pub metrics_path: Option<PathBuf>,
}

/// Описание опции: ключ TOML (он же `--ключ-с-дефисами` и `COREDB_КЛЮЧ`), значение по умолчанию, справка.
pub const OPTIONS: &[(&str, &str, &str)] = &[
    ("data_dir", "./data", "каталог данных"),
    (
        "memory_limit",
        "75%",
        "лимит памяти: байты, 512MB, 8GB или N% от RAM/cgroup",
    ),
    (
        "threads",
        "0",
        "число потоков исполнения; 0 = число ядер с учётом cgroup",
    ),
    (
        "block_cache_size",
        "40%",
        "кэш блоков: абсолютный размер или % от memory_limit",
    ),
    (
        "query_memory",
        "40%",
        "квота памяти запросов: размер или % от memory_limit",
    ),
    (
        "ingest_memory",
        "30%",
        "квота памяти загрузки: размер или % от memory_limit",
    ),
    ("default_shards", "1", "число шардов новой таблицы по умолчанию"),
    ("default_replicas", "0", "число реплик по умолчанию"),
    ("compression", "lz4", "общее сжатие блоков: none | lz4 | zstd"),
    ("block_rows", "8192", "строк в блоке колонки"),
    ("log_level", "info", "off | error | warn | info | debug | trace"),
    ("log_format", "text", "text | json"),
    ("log_modules", "", "уровни по модулям: exec=debug,merge=warn"),
    ("node_role", "all", "all | data | query | ingest"),
    ("slow_query_ms", "100", "порог журнала медленных операций, мс"),
    ("io_mode", "pread", "pread | mmap"),
    ("pin_threads", "false", "привязка потоков к ядрам (Linux)"),
    ("merge_threads", "1", "потоков фонового слияния"),
    (
        "merge_max_bytes_per_sec",
        "0",
        "ограничение записи при слиянии, байт/с; 0 = без ограничения",
    ),
    ("metrics_path", "", "файл для экспорта метрик Prometheus"),
];

/// Разбор «8GB», «512mb», «1048576».
pub fn parse_size(s: &str) -> Option<u64> {
    let t = s.trim().to_ascii_lowercase();
    let (num, mult) = [
        ("tb", 1u64 << 40),
        ("gb", 1 << 30),
        ("mb", 1 << 20),
        ("kb", 1 << 10),
        ("b", 1),
    ]
    .iter()
    .find_map(|(suf, m)| t.strip_suffix(suf).map(|n| (n.trim().to_string(), *m)))
    .unwrap_or((t.clone(), 1));
    let v: f64 = num.parse().ok()?;
    (v.is_finite() && v >= 0.0).then_some((v * mult as f64) as u64)
}

fn size_or_percent(key: &str, s: &str, base: u64) -> Result<u64> {
    if let Some(p) = s.trim().strip_suffix('%') {
        let p: f64 = p
            .trim()
            .parse()
            .map_err(|_| Error::Config(format!("{key}: неверный процент '{s}'")))?;
        if !(p > 0.0 && p <= 100.0) {
            return Err(Error::Config(format!(
                "{key}: процент должен быть в (0, 100], получено '{s}'"
            )));
        }
        return Ok((base as f64 * p / 100.0) as u64);
    }
    parse_size(s).ok_or_else(|| {
        Error::Config(format!(
            "{key}: ожидается размер (например 8GB) или процент, получено '{s}'"
        ))
    })
}

/// Результат разбора командной строки.
pub struct Cli {
    pub command: Option<String>,
    pub config_file: Option<PathBuf>,
    pub overrides: BTreeMap<String, String>,
    pub rest: Vec<String>,
}

/// Разобрать аргументы: `[команда] [--config файл] [--ключ значение | --ключ=значение] [прочее]`.
pub fn parse_cli(args: &[String]) -> Result<Cli> {
    let mut cli = Cli {
        command: None,
        config_file: None,
        overrides: BTreeMap::new(),
        rest: vec![],
    };
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if let Some(flag) = a.strip_prefix("--") {
            let (k, v) = match flag.split_once('=') {
                Some((k, v)) => (k.to_string(), Some(v.to_string())),
                None => (flag.to_string(), None),
            };
            let key = k.replace('-', "_");
            let known = key == "config" || OPTIONS.iter().any(|(n, _, _)| *n == key);
            if !known {
                // неизвестные флаги отдаём команде (например --rows для gen)
                cli.rest.push(a.clone());
                i += 1;
                continue;
            }
            let val = match v {
                Some(v) => v,
                None => {
                    i += 1;
                    args.get(i)
                        .cloned()
                        .ok_or_else(|| Error::Config(format!("флаг --{k} требует значение")))?
                }
            };
            if key == "config" {
                cli.config_file = Some(PathBuf::from(val));
            } else {
                cli.overrides.insert(key, val);
            }
        } else if cli.command.is_none() {
            cli.command = Some(a.clone());
        } else {
            cli.rest.push(a.clone());
        }
        i += 1;
    }
    Ok(cli)
}

impl Config {
    /// Собрать конфигурацию из всех источников. `env` — пары (имя, значение) окружения.
    pub fn load(cli: &Cli, env: &[(String, String)]) -> Result<Config> {
        let mut raw: BTreeMap<String, String> =
            OPTIONS.iter().map(|(k, d, _)| (k.to_string(), d.to_string())).collect();
        let file = cli.config_file.clone().or_else(|| {
            env.iter()
                .find(|(k, _)| k == "COREDB_CONFIG")
                .map(|(_, v)| PathBuf::from(v))
        });
        if let Some(path) = file {
            let text = std::fs::read_to_string(&path).map_err(|e| {
                Error::Config(format!(
                    "не удалось прочитать файл конфигурации {}: {e}",
                    path.display()
                ))
            })?;
            let table: toml::Table = text
                .parse()
                .map_err(|e| Error::Config(format!("{}: ошибка TOML: {e}", path.display())))?;
            for (k, v) in table {
                if !raw.contains_key(&k) {
                    return Err(Error::Config(format!("{}: неизвестная опция '{k}'", path.display())));
                }
                let s = match v {
                    toml::Value::String(s) => s,
                    toml::Value::Table(t) if k == "log_modules" => t
                        .iter()
                        .map(|(m, l)| format!("{m}={}", l.as_str().unwrap_or("")))
                        .collect::<Vec<_>>()
                        .join(","),
                    other => other.to_string(),
                };
                raw.insert(k, s);
            }
        }
        for (k, v) in env {
            if let Some(name) = k.strip_prefix("COREDB_") {
                let key = name.to_ascii_lowercase();
                if raw.contains_key(&key) {
                    raw.insert(key, v.clone());
                }
            }
        }
        for (k, v) in &cli.overrides {
            raw.insert(k.clone(), v.clone());
        }
        Self::from_raw(&raw)
    }

    fn from_raw(raw: &BTreeMap<String, String>) -> Result<Config> {
        let get = |k: &str| raw.get(k).map(|s| s.trim()).unwrap_or("");
        let num = |k: &str| -> Result<u64> {
            get(k)
                .parse::<u64>()
                .map_err(|_| Error::Config(format!("{k}: ожидается целое число ≥ 0, получено '{}'", get(k))))
        };
        let boolean = |k: &str| -> Result<bool> {
            match get(k) {
                "true" | "1" | "yes" => Ok(true),
                "false" | "0" | "no" | "" => Ok(false),
                v => Err(Error::Config(format!("{k}: ожидается true/false, получено '{v}'"))),
            }
        };
        let total = sysinfo::total_memory();
        let memory_limit = size_or_percent("memory_limit", get("memory_limit"), total)?;
        if memory_limit < (16 << 20) {
            return Err(Error::Config(format!(
                "memory_limit: минимум 16MB, получено {memory_limit} байт"
            )));
        }
        if memory_limit > total {
            return Err(Error::Config(format!(
                "memory_limit ({memory_limit} байт) больше доступной памяти ({total} байт с учётом cgroup)"
            )));
        }
        let sub = |k: &str| -> Result<usize> {
            let v = size_or_percent(k, get(k), memory_limit)?;
            if v > memory_limit {
                return Err(Error::Config(format!(
                    "{k} ({v} байт) больше memory_limit ({memory_limit} байт)"
                )));
            }
            Ok(v as usize)
        };
        let cpus = sysinfo::available_cpus();
        let threads = match num("threads")? {
            0 => cpus,
            n if n > 1024 => return Err(Error::Config(format!("threads: слишком много ({n}), максимум 1024"))),
            n => n as usize,
        };
        let default_shards = num("default_shards")?;
        if !(1..=4096).contains(&default_shards) {
            return Err(Error::Config(format!(
                "default_shards: допустимо 1..=4096, получено {default_shards}"
            )));
        }
        let default_replicas = num("default_replicas")?;
        if default_replicas > 16 {
            return Err(Error::Config(format!(
                "default_replicas: допустимо 0..=16, получено {default_replicas}"
            )));
        }
        let block_rows = num("block_rows")?;
        if !(256..=1 << 20).contains(&block_rows) {
            return Err(Error::Config(format!(
                "block_rows: допустимо 256..=1048576, получено {block_rows}"
            )));
        }
        let compression = Compression::parse(get("compression")).ok_or_else(|| {
            Error::Config(format!(
                "compression: ожидается none|lz4|zstd, получено '{}'",
                get("compression")
            ))
        })?;
        let log_level = Level::parse(get("log_level"))
            .ok_or_else(|| Error::Config(format!("log_level: неизвестный уровень '{}'", get("log_level"))))?;
        let log_format = match get("log_format") {
            "text" => Format::Text,
            "json" => Format::Json,
            v => {
                return Err(Error::Config(format!(
                    "log_format: ожидается text|json, получено '{v}'"
                )))
            }
        };
        let mut log_modules = Vec::new();
        for part in get("log_modules").split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (m, l) = part
                .split_once('=')
                .ok_or_else(|| Error::Config(format!("log_modules: ожидается модуль=уровень, получено '{part}'")))?;
            let module = Module::parse(m.trim())
                .ok_or_else(|| Error::Config(format!("log_modules: неизвестный модуль '{m}'")))?;
            let level = Level::parse(l.trim())
                .ok_or_else(|| Error::Config(format!("log_modules: неизвестный уровень '{l}'")))?;
            log_modules.push((module, level));
        }
        let node_role = match get("node_role") {
            "all" => NodeRole::All,
            "data" => NodeRole::Data,
            "query" => NodeRole::Query,
            "ingest" => NodeRole::Ingest,
            v => {
                return Err(Error::Config(format!(
                    "node_role: ожидается all|data|query|ingest, получено '{v}'"
                )))
            }
        };
        let io_mode = match get("io_mode") {
            "pread" => IoMode::Pread,
            "mmap" => IoMode::Mmap,
            v => return Err(Error::Config(format!("io_mode: ожидается pread|mmap, получено '{v}'"))),
        };
        if get("data_dir").is_empty() {
            return Err(Error::Config("data_dir: путь не может быть пустым".into()));
        }
        let merge_threads = num("merge_threads")? as usize;
        if merge_threads == 0 || merge_threads > threads.max(1) * 4 {
            return Err(Error::Config(format!(
                "merge_threads: допустимо 1..={}, получено {merge_threads}",
                threads * 4
            )));
        }
        Ok(Config {
            data_dir: PathBuf::from(get("data_dir")),
            memory_limit: memory_limit as usize,
            threads,
            block_cache_size: sub("block_cache_size")?,
            query_memory: sub("query_memory")?,
            ingest_memory: sub("ingest_memory")?,
            default_shards: default_shards as u32,
            default_replicas: default_replicas as u32,
            compression,
            block_rows: block_rows as u32,
            log_level,
            log_format,
            log_modules,
            node_role,
            slow_query_ms: num("slow_query_ms")?,
            io_mode,
            pin_threads: boolean("pin_threads")?,
            merge_threads,
            merge_max_bytes_per_sec: num("merge_max_bytes_per_sec")?,
            metrics_path: (!get("metrics_path").is_empty()).then(|| PathBuf::from(get("metrics_path"))),
        })
    }

    pub fn defaults() -> Result<Config> {
        Self::load(&parse_cli(&[])?, &[])
    }

    /// Применить настройки логирования (вызывается при старте и при перечитывании конфигурации).
    pub fn apply_logging(&self) {
        crate::log::set_all_levels(self.log_level);
        crate::log::set_format(self.log_format);
        for (m, l) in &self.log_modules {
            crate::log::set_level(*m, *l);
        }
    }

    /// Итоговая конфигурация в виде TOML (все размеры — в байтах).
    pub fn to_toml(&self) -> String {
        let mut s = String::new();
        let _ = writeln!(s, "data_dir = {:?}", self.data_dir.display().to_string());
        let _ = writeln!(s, "memory_limit = \"{}\"", self.memory_limit);
        let _ = writeln!(s, "threads = {}", self.threads);
        let _ = writeln!(s, "block_cache_size = \"{}\"", self.block_cache_size);
        let _ = writeln!(s, "query_memory = \"{}\"", self.query_memory);
        let _ = writeln!(s, "ingest_memory = \"{}\"", self.ingest_memory);
        let _ = writeln!(s, "default_shards = {}", self.default_shards);
        let _ = writeln!(s, "default_replicas = {}", self.default_replicas);
        let _ = writeln!(s, "compression = \"{}\"", self.compression.as_str());
        let _ = writeln!(s, "block_rows = {}", self.block_rows);
        let _ = writeln!(s, "log_level = \"{}\"", self.log_level.as_str());
        let _ = writeln!(
            s,
            "log_format = \"{}\"",
            if self.log_format == Format::Json {
                "json"
            } else {
                "text"
            }
        );
        let mods: Vec<String> = self
            .log_modules
            .iter()
            .map(|(m, l)| format!("{}={}", m.name(), l.as_str()))
            .collect();
        let _ = writeln!(s, "log_modules = \"{}\"", mods.join(","));
        let _ = writeln!(s, "node_role = \"{}\"", self.node_role.as_str());
        let _ = writeln!(s, "slow_query_ms = {}", self.slow_query_ms);
        let _ = writeln!(
            s,
            "io_mode = \"{}\"",
            if self.io_mode == IoMode::Mmap { "mmap" } else { "pread" }
        );
        let _ = writeln!(s, "pin_threads = {}", self.pin_threads);
        let _ = writeln!(s, "merge_threads = {}", self.merge_threads);
        let _ = writeln!(s, "merge_max_bytes_per_sec = {}", self.merge_max_bytes_per_sec);
        let _ = writeln!(
            s,
            "metrics_path = {:?}",
            self.metrics_path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_default()
        );
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn sizes() {
        assert_eq!(parse_size("8GB"), Some(8 << 30));
        assert_eq!(parse_size("512 mb"), Some(512 << 20));
        assert_eq!(parse_size("1024"), Some(1024));
        assert_eq!(parse_size("1.5kb"), Some(1536));
        assert_eq!(parse_size("abc"), None);
        assert_eq!(parse_size("-1"), None);
    }

    #[test]
    fn precedence_cli_env_file_default() {
        let dir = std::env::temp_dir().join(format!("cdb-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("c.toml");
        std::fs::write(&f, "threads = 3\ndefault_shards = 5\ncompression = \"zstd\"\nmemory_limit = \"64MB\"\n[log_modules]\nexec = \"debug\"\n").unwrap();
        let cli = parse_cli(&args(&[
            "serve",
            "--config",
            f.to_str().unwrap(),
            "--default-shards=9",
            "--rows",
            "5",
        ]))
        .unwrap();
        assert_eq!(cli.command.as_deref(), Some("serve"));
        assert_eq!(cli.rest, args(&["--rows", "5"]));
        let env = vec![
            ("COREDB_THREADS".to_string(), "7".to_string()),
            ("COREDB_DEFAULT_SHARDS".to_string(), "8".to_string()),
            ("UNRELATED".to_string(), "x".to_string()),
        ];
        let c = Config::load(&cli, &env).unwrap();
        assert_eq!(c.default_shards, 9, "CLI важнее env");
        assert_eq!(c.threads, 7, "env важнее файла");
        assert_eq!(c.compression, Compression::Zstd, "файл важнее значения по умолчанию");
        assert_eq!(c.default_replicas, 0, "значение по умолчанию");
        assert_eq!(c.memory_limit, 64 << 20);
        assert_eq!(c.block_cache_size, (64usize << 20) * 40 / 100);
        assert_eq!(c.log_modules, vec![(Module::Exec, Level::Debug)]);
        // вывод конфигурации разбирается обратно
        let f2 = dir.join("out.toml");
        std::fs::write(&f2, c.to_toml()).unwrap();
        let c2 = Config::load(&parse_cli(&args(&["--config", f2.to_str().unwrap()])).unwrap(), &[]).unwrap();
        assert_eq!(c2.to_toml(), c.to_toml());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn validation_messages() {
        let bad = |a: &[&str]| {
            Config::load(&parse_cli(&args(a)).unwrap(), &[])
                .unwrap_err()
                .to_string()
        };
        assert!(bad(&["--compression", "gzip"]).contains("none|lz4|zstd"));
        assert!(bad(&["--memory-limit", "150%"]).contains("процент"));
        assert!(bad(&["--memory-limit", "1MB"]).contains("минимум"));
        assert!(bad(&["--default-shards", "0"]).contains("1..=4096"));
        assert!(bad(&["--threads", "x"]).contains("целое"));
        assert!(bad(&["--log-level", "loud"]).contains("уровень"));
        assert!(bad(&["--log-modules", "nope=info"]).contains("неизвестный модуль"));
        assert!(bad(&["--block-cache-size", "9999TB"]).contains("больше memory_limit"));
        assert!(bad(&["--config", "/nonexistent/x.toml"]).contains("не удалось прочитать"));
        assert!(parse_cli(&args(&["--threads"])).is_err());
        let d = Config::defaults().unwrap();
        assert!(d.threads >= 1 && d.memory_limit > 0);
    }
}
