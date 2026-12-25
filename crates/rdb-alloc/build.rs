//! Whether the compiler lets this crate use the interface it needs (see `.cargo/config.toml` of the workspace) and has it
//! in the form this crate knows. With `RYNTAR_REQUIRE_REFUSAL` set, as for the images, a build without it fails.
use std::process::{Command, Stdio};

const PROBE: &str = "#![feature(alloc_error_hook)]
pub fn set() { std::alloc::set_alloc_error_hook(|l| { let _: usize = l.size(); }); }
";

/// Compiles a few lines that use it.
fn compiles() -> bool {
    let var = |k: &str| std::env::var(k).unwrap_or_default();
    let dir = var("OUT_DIR");
    let file = format!("{dir}/probe.rs");
    if std::fs::write(&file, PROBE).is_err() {
        return false;
    }
    Command::new(var("RUSTC"))
        .args([
            "--crate-name",
            "probe",
            "--crate-type",
            "lib",
            "--emit",
            "metadata",
            "--edition",
            "2021",
        ])
        .args(["--target", &var("TARGET"), "--out-dir", &dir, &file])
        .env("RUSTC_BOOTSTRAP", "1")
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=RUSTC_BOOTSTRAP");
    println!("cargo:rerun-if-env-changed=RYNTAR_REQUIRE_REFUSAL");
    println!("cargo:rustc-check-cfg=cfg(refusal_hook)");
    let allowed = std::env::var("RUSTC_BOOTSTRAP").unwrap_or_default();
    if (allowed == "1" || allowed.split(',').any(|c| c == "cdb_alloc")) && compiles() {
        println!("cargo:rustc-cfg=refusal_hook");
        return;
    }
    assert!(
        std::env::var_os("RYNTAR_REQUIRE_REFUSAL").is_none(),
        "the interface `set_alloc_error_hook` cannot be used: RUSTC_BOOTSTRAP=cdb_alloc is missing, or this compiler has another form of it"
    );
    println!("cargo:warning=a request that takes more memory than there is may end the server: `set_alloc_error_hook` cannot be used in this build");
}
