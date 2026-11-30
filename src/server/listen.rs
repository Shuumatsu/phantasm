//! 服务的入口：绑定各核的监听，为每个核启动线程，任何一个核退出时停下其余核。

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use super::metrics::ClusterMetrics;
use super::per_core::{self, CoreError, CoreSetup};
use super::placement::plan_placements;
use crate::config::{ConfigError, ServerConfig};
use crate::engine::Message;
use crate::net::TcpListener;
use crate::runtime::cores::CoreId;
use crate::runtime::group::{Shutdown, group};
use crate::runtime::mailbox::CoreMailbox;

const LISTEN_BACKLOG: i32 = 1024;

/// 每条核间通道的容量；通道满时，消息进发送核的溢出队列。
const MAILBOX_CAPACITY: usize = 256;

#[derive(Debug, thiserror::Error)]
pub enum BindError {
    #[error("配置无效：{0}")]
    Config(#[from] ConfigError),
    #[error("无法监听：{0}")]
    Io(#[from] io::Error),
    #[error("无法建立共享内存指标表：{0}")]
    Metrics(#[source] io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("无法启动核 {core} 的线程：{source}")]
    Spawn { core: CoreId, source: io::Error },
    #[error("核 {core} 退出：{source}")]
    Core { core: CoreId, source: CoreError },
    #[error("核 {core} 的线程 panic")]
    Panicked { core: CoreId },
}

/// 每核一个监听，共用同一个端口。
pub struct Server {
    config: ServerConfig,
    listeners: Vec<TcpListener>,
    metrics: Arc<ClusterMetrics>,
}

impl Server {
    /// 先绑定一个监听解析出端口，其余核的监听以同一端口绑定；单核时不共用端口。
    pub fn bind(config: ServerConfig) -> Result<Self, BindError> {
        config.validate()?;
        let listeners = if config.cores == 1 {
            vec![TcpListener::bind(config.listen_address, LISTEN_BACKLOG)?]
        } else {
            let first = TcpListener::bind_shared(config.listen_address, LISTEN_BACKLOG)?;
            let address = first.local_address();
            let mut listeners = Vec::with_capacity(config.cores);
            listeners.push(first);
            for _ in 1..config.cores {
                listeners.push(TcpListener::bind_shared(address, LISTEN_BACKLOG)?);
            }
            listeners
        };
        let port = listeners[0].local_address().port();
        let metrics = Arc::new(ClusterMetrics::create(&config, port).map_err(BindError::Metrics)?);
        Ok(Self {
            config,
            listeners,
            metrics,
        })
    }

    pub fn local_address(&self) -> SocketAddr {
        self.listeners[0].local_address()
    }

    /// 每核一个绑核的线程，各自拥有一个监听、事件循环、engine 与连接。任何一个核退出时，其余核
    /// 随之停下：键落在退出核上的单元不再完成，其余核单独运行没有意义。全部核的线程退出之后，
    /// 返回第一个退出的核的缘由；唤醒失败的核不等它的线程。panic 展开的构建（开发与测试）里，核
    /// 的 panic 也作为缘由返回；release 构建的 panic 直接中止进程。
    pub fn run(self) -> Result<Infallible, RunError> {
        let Self {
            config,
            listeners,
            metrics,
        } = self;
        let cores = listeners.len();
        let placements = plan_placements(cores);
        let (members, shutdown) = group(cores);
        let mailboxes: Vec<Option<CoreMailbox<Message>>> = if cores == 1 {
            vec![None]
        } else {
            CoreMailbox::network(cores, MAILBOX_CAPACITY)
                .into_iter()
                .map(Some)
                .collect()
        };
        let config = Arc::new(config);
        let epoch = Instant::now();
        metrics.mark_started();
        let (exits, first_exit) = mpsc::channel();
        let mut threads = Vec::with_capacity(cores);
        let mut spawn_failure = None;

        for (((listener, member), mailbox), placement) in listeners
            .into_iter()
            .zip(members)
            .zip(mailboxes)
            .zip(placements)
        {
            let core = member.core();
            let setup = CoreSetup {
                placement,
                member,
                listener,
                mailbox,
                epoch,
                config: Arc::clone(&config),
                metrics: Arc::clone(&metrics),
            };
            let exits = exits.clone();
            let spawned = thread::Builder::new()
                // Linux 的线程名至多 15 字节，超出的部分被截掉。
                .name(format!("phantasm-{core}"))
                .spawn(move || {
                    let report = ExitReport {
                        core,
                        exits,
                        sent: false,
                    };
                    let Err(source) = per_core::run(setup);
                    report.send(RunError::Core { core, source });
                });
            match spawned {
                Ok(thread) => threads.push(thread),
                Err(source) => {
                    spawn_failure = Some(RunError::Spawn { core, source });
                    break;
                }
            }
        }
        drop(exits);
        let first = match spawn_failure {
            Some(failure) => failure,
            None => first_exit.recv().expect("每个核的线程退出时都报告缘由"),
        };
        stop_all(&shutdown, threads);
        Err(first)
    }
}

/// 让其余核停下，等全部核的线程退出；`threads` 按核号排列。唤醒失败的核留在内核里等待，不等它
/// 的线程。
fn stop_all(shutdown: &Shutdown, threads: Vec<JoinHandle<()>>) {
    let unwoken: Vec<CoreId> = shutdown
        .stop()
        .into_iter()
        .map(|failure| {
            tracing::error!(core = %failure.peer, error = %failure.source, "无法唤醒核，它留在后台运行");
            failure.peer
        })
        .collect();
    for (index, thread) in threads.into_iter().enumerate() {
        if !unwoken.contains(&CoreId::new(index)) {
            // 核的 panic 已经由它的退出报告交出。
            let _ = thread.join();
        }
    }
}

/// 核的线程退出时报告缘由，恰好一次：`run` 返回的错误，或者 panic 展开时由析构报告。
struct ExitReport {
    core: CoreId,
    exits: mpsc::Sender<RunError>,
    sent: bool,
}

impl ExitReport {
    fn send(mut self, error: RunError) {
        self.sent = true;
        // `run` 只取第一份报告，或者启动线程失败时一份也不取：其余的报告无人去取。
        let _ = self.exits.send(error);
    }
}

impl Drop for ExitReport {
    fn drop(&mut self) {
        if !self.sent {
            let _ = self.exits.send(RunError::Panicked { core: self.core });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::mpsc;
    use std::thread;

    use super::{CoreError, ExitReport, RunError};
    use crate::runtime::cores::CoreId;

    #[test]
    fn a_core_reports_its_exit_exactly_once() {
        let (exits, reported) = mpsc::channel();
        let report = ExitReport {
            core: CoreId::new(1),
            exits: exits.clone(),
            sent: false,
        };
        report.send(RunError::Core {
            core: CoreId::new(1),
            source: CoreError::Accept(io::Error::other("监听关闭")),
        });
        let panicking = thread::spawn(move || {
            let _report = ExitReport {
                core: CoreId::new(2),
                exits,
                sent: false,
            };
            panic!("核的线程 panic");
        });
        assert!(panicking.join().is_err());

        let exits: Vec<_> = reported.iter().collect();
        assert!(
            matches!(
                exits.as_slice(),
                [RunError::Core { core: first, .. }, RunError::Panicked { core: second }]
                    if *first == CoreId::new(1) && *second == CoreId::new(2)
            ),
            "正常退出只报告返回的错误，panic 的线程由析构报告：{exits:?}"
        );
    }
}
