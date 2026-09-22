# phantasm —— 开发命令入口
#
# 本机（macOS）只能编译/测试平台无关的三层：protocol / command / store。
# runtime / net / server 需要 io_uring，必须在 OrbStack 的 Linux 机器里跑。
#
# 注意：OrbStack 把仓库通过 virtiofs 挂进 VM，在挂载点上写构建产物非常慢，
# 所以 Linux 侧的 CARGO_TARGET_DIR 指向 VM 自己的文件系统。

orb_machine := "arch"
repo        := justfile_directory()
# VM 本地磁盘上的 target 目录，避开 virtiofs
linux_target := "/home/$USER/.cache/phantasm-target"

_orb := "orb -m " + orb_machine + " bash -lc"

default: check test

# --- 本机（macOS）：快速回路，只覆盖平台无关层 -----------------------------

check:
    cargo check --all-targets

test:
    cargo test

fmt:
    cargo fmt --all

lint:
    cargo clippy --all-targets -- -D warnings

# --- Linux（OrbStack）：完整构建与测试 -------------------------------------

linux-check:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{linux_target}} cargo check --all-targets'

linux-test:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{linux_target}} cargo test'

linux-lint:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{linux_target}} cargo clippy --all-targets -- -D warnings'

linux-build-release:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{linux_target}} cargo build --release'

# 在 VM 里启动服务（前台）
run *ARGS:
    {{_orb}} 'cd {{repo}} && CARGO_TARGET_DIR={{linux_target}} RUST_LOG=info cargo run -- {{ARGS}}'

# 打印 VM 的内核与 io_uring 能力，确认特性可用
linux-env:
    {{_orb}} 'uname -r; nproc; ulimit -n; ulimit -l; rustc --version'

# 提交前的完整门禁
ci: fmt lint test linux-lint linux-test
