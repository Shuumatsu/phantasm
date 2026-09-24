# phantasm —— 开发命令入口
#
# 只支持 Linux，所有命令都在 OrbStack 的 Linux 机器里执行。
#
# 注意：OrbStack 把仓库通过 virtiofs 挂进 VM，在挂载点上写构建产物非常慢，
# 所以 CARGO_TARGET_DIR 指向 VM 自己的文件系统。

orb_machine := "arch"
repo        := justfile_directory()
# VM 本地磁盘上的 target 目录，避开 virtiofs
target_dir  := "/home/$USER/.cache/phantasm-target"

_orb := "orb -m " + orb_machine + " bash -lc"

default: check test

check:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo check --all-targets'

test:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo test'

fmt:
    {{_orb}} 'cd {{repo}} && cargo fmt --all'

lint:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo clippy --all-targets -- -D warnings'

build-release:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} cargo build --release'

# 在 VM 里启动服务（前台）
run *ARGS:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{target_dir}} RUST_LOG=info cargo run -- {{ARGS}}'

# 打印 VM 的内核与 io_uring 能力，确认特性可用
env:
    {{_orb}} 'uname -r; nproc; ulimit -n; ulimit -l; rustc --version'

# 提交前的完整门禁
ci: fmt lint test
