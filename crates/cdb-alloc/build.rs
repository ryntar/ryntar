//! Whether the compiler lets this crate use the interface it needs (see `.cargo/config.toml` of the workspace).
fn main() {
    println!("cargo:rerun-if-env-changed=RUSTC_BOOTSTRAP");
    println!("cargo:rustc-check-cfg=cfg(refusal_hook)");
    let allowed = std::env::var("RUSTC_BOOTSTRAP").unwrap_or_default();
    if allowed == "1" || allowed.split(',').any(|c| c == "cdb_alloc") {
        println!("cargo:rustc-cfg=refusal_hook");
    }
}
