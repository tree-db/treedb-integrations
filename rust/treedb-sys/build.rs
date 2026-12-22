use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=TREEDB_CABI_DIR");
    println!("cargo:rerun-if-env-changed=TREEDB_NO_RPATH");
    println!("cargo:rerun-if-changed=../../cabi/build.sh");
    println!("cargo:rerun-if-changed=../../cabi/go.mod");
    println!("cargo:rerun-if-changed=../../cabi/go.sum");
    println!("cargo:rerun-if-changed=../../cabi/db.go");
    println!("cargo:rerun-if-changed=../../cabi/kv.go");
    println!("cargo:rerun-if-changed=../../cabi/collections.go");
    println!("cargo:rerun-if-changed=../../cabi/compact.go");
    println!("cargo:rerun-if-changed=../../cabi/ingest.go");
    println!("cargo:rerun-if-changed=../../cabi/sql.go");
    println!("cargo:rerun-if-changed=../../cabi/handles.go");
    println!("cargo:rerun-if-changed=../../cabi/errors.go");

    let lib_dir = if let Ok(prebuilt) = env::var("TREEDB_CABI_DIR") {
        let p = PathBuf::from(prebuilt);
        if !p.exists() {
            panic!("TREEDB_CABI_DIR does not exist: {}", p.display());
        }
        p.canonicalize().unwrap_or(p)
    } else {
        let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR unset"));
        let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR unset"));
        let build_script = manifest_dir.join("../../cabi/build.sh");
        let status = Command::new("bash")
            .arg(&build_script)
            .arg(&out_dir)
            .status()
            .expect("failed to execute cabi/build.sh");
        if !status.success() {
            panic!("cabi/build.sh failed with status {status}");
        }
        out_dir.canonicalize().unwrap_or(out_dir)
    };

    println!("cargo:rustc-link-search=native={}", lib_dir.display());
    println!("cargo:rustc-link-lib=dylib=treedb");
    println!("cargo:lib_dir={}", lib_dir.display());

    let no_rpath = env::var("TREEDB_NO_RPATH")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if !no_rpath {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib_dir.display());
    }
}
