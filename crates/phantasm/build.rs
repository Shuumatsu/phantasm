use std::env;
use std::path::PathBuf;

const ARENA_OPTIONS: &str = "src/alloc/arena_options.c";

fn main() {
    let mimalloc_headers = PathBuf::from(
        env::var_os("DEP_MIMALLOC_INCLUDE_DIR").expect("libmimalloc-sys 给出它的头文件目录"),
    );
    println!("cargo:rerun-if-changed={ARENA_OPTIONS}");
    cc::Build::new()
        .file(ARENA_OPTIONS)
        .include(mimalloc_headers)
        .compile("phantasm_arena_options");
}
