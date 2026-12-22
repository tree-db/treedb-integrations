use std::env;

fn main() {
    println!("cargo:rerun-if-env-changed=TREEDB_NO_RPATH");
    let no_rpath = env::var("TREEDB_NO_RPATH")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    // Cargo scopes `rustc-link-arg` to this package's own tests/examples;
    // downstream executables must locate `libtreedb.{so,dylib}` via
    // LD_LIBRARY_PATH/DYLD_LIBRARY_PATH, a system lib dir, or their own
    // `-Wl,-rpath` (see `rust/README.md`).
    if !no_rpath {
        if let Ok(lib_dir) = env::var("DEP_TREEDB_LIB_DIR") {
            println!("cargo:rustc-link-arg=-Wl,-rpath,{lib_dir}");
        }
    }
}
