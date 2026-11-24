# 只支持 Linux，所有命令都在 OrbStack 的 Linux 机器里执行。
# 仓库经 virtiofs 挂进 VM，在挂载点上写构建产物非常慢，所以 target 目录放在 VM 本地磁盘。

orb_machine := "arch"
repo        := justfile_directory()
target_dir  := "/home/$USER/.cache/phantasm-target"

_orb := "orb -m " + orb_machine + " bash -lc"

default: check test

check:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo check --all-targets'
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo check -p phantasm-core --features observe --target wasm32-unknown-unknown'

test:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo test'

fmt:
    {{_orb}} 'cd {{repo}} && cargo fmt --all'

lint:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo clippy --all-targets -- -D warnings'
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo clippy -p phantasm-core --features observe -- -D warnings'

build-release:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo build --release'

# 单 shard 负载的吞吐与延迟基准
bench:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo bench --bench kv_load'

# 在 VM 里启动服务（前台）
run *ARGS:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} RUST_LOG=info cargo run -p phantasm -- {{ARGS}}'

# 打印 VM 的内核与 io_uring 能力，确认特性可用
env:
    {{_orb}} 'uname -r; nproc; ulimit -n; ulimit -l; rustc --version'

# 提交前的完整门禁
ci: fmt lint test
