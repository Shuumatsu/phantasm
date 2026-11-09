use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use phantasm_core::engine::Message;
use phantasm_cores::CoreId;
use phantasm_metrics::{
    ClusterMetrics, MetricsDestinationError, StagedMetrics, check_replaceable_destination,
};
use phantasm_runtime::group::{Shutdown, group};
use phantasm_runtime::mailbox::CoreMailbox;
use phantasm_runtime::net::TcpListener;

use super::per_core::{self, CoreError, CoreSetup};
use super::placement::plan_placements;
use crate::config::{ConfigError, ServerConfig};

const LISTEN_BACKLOG: i32 = 1024;
const MAILBOX_SEGMENT_CAPACITY: usize = 256;

#[derive(Debug, thiserror::Error)]
pub enum BindError {
    #[error("配置无效：{0}")]
    Config(#[from] ConfigError),
    #[error("指标路径不可用：{0}")]
    MetricsPath(#[from] MetricsDestinationError),
    #[error("无法监听：{0}")]
    Io(#[from] io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error("无法建立共享内存指标表：{0}")]
    StageMetrics(MetricsDestinationError),
    #[error("无法发布共享内存指标表：{0}")]
    PublishMetrics(MetricsDestinationError),
    #[error("无法启动核 {core} 的线程：{source}")]
    Spawn { core: CoreId, source: io::Error },
    #[error("核 {core} 初始化失败：{source}")]
    CoreSetup { core: CoreId, source: io::Error },
    #[error("核 {core} 初始化期间 panic")]
    Panicked { core: CoreId },
}

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error(transparent)]
    Start(#[from] StartError),
    #[error("核 {core} 退出：{source}")]
    Core { core: CoreId, source: CoreError },
    #[error("核 {core} 的线程 panic")]
    Panicked { core: CoreId },
}

pub struct Server {
    config: ServerConfig,
    listeners: Vec<TcpListener>,
}

pub struct RunningServer {
    address: SocketAddr,
    _metrics: Arc<ClusterMetrics>,
    shutdown: Shutdown,
    threads: Vec<JoinHandle<()>>,
    first_exit: mpsc::Receiver<RunError>,
}

impl Server {
    pub fn bind(config: ServerConfig) -> Result<Self, BindError> {
        config.validate()?;
        if let Some(path) = &config.metrics_path {
            check_replaceable_destination(path)?;
        }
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
        Ok(Self { config, listeners })
    }

    pub fn local_address(&self) -> SocketAddr {
        self.listeners[0].local_address()
    }

    pub fn start(self) -> Result<RunningServer, StartError> {
        let Self { config, listeners } = self;
        let address = listeners[0].local_address();
        let staged_metrics = StagedMetrics::stage(
            &config.metrics_deployment(address.port()),
            config.metrics_path.as_deref(),
        )
        .map_err(StartError::StageMetrics)?;
        let metrics = staged_metrics.handle();

        let cores = listeners.len();
        let placements = plan_placements(cores);
        let (members, shutdown) = group(cores);
        let mailboxes: Vec<Option<CoreMailbox<Message>>> = if cores == 1 {
            vec![None]
        } else {
            CoreMailbox::network(cores, MAILBOX_SEGMENT_CAPACITY)
                .into_iter()
                .map(Some)
                .collect()
        };
        let config = Arc::new(config);
        let epoch = Instant::now();
        let gate = Arc::new(StartGate::new());
        let (ready_tx, ready_rx) = mpsc::channel();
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
            let ready_tx = ready_tx.clone();
            let gate = Arc::clone(&gate);
            let exits = exits.clone();
            let spawned = thread::Builder::new()
                .name(format!("phantasm-{core}"))
                .spawn(move || {
                    let startup = StartupReport {
                        core,
                        reports: ready_tx,
                        sent: false,
                    };
                    let prepared = match per_core::prepare(setup) {
                        Ok(prepared) => {
                            startup.ready();
                            prepared
                        }
                        Err(source) => {
                            startup.failed(source);
                            return;
                        }
                    };
                    if gate.wait() == StartDecision::Abort {
                        return;
                    }
                    let report = ExitReport {
                        core,
                        exits,
                        sent: false,
                    };
                    let Err(source) = prepared.serve();
                    report.send(RunError::Core { core, source });
                });
            match spawned {
                Ok(thread) => threads.push(thread),
                Err(source) => {
                    spawn_failure = Some(StartError::Spawn { core, source });
                    break;
                }
            }
        }
        drop(ready_tx);
        drop(exits);

        if let Some(failure) = spawn_failure {
            gate.abort();
            stop_all(&shutdown, threads);
            return Err(failure);
        }

        for _ in 0..cores {
            match ready_rx.recv().expect("每个核初始化完成或退出时都发送报告") {
                StartupOutcome::Ready => {}
                StartupOutcome::Failed(failure) => {
                    gate.abort();
                    stop_all(&shutdown, threads);
                    return Err(failure);
                }
            }
        }

        let published_metrics = match staged_metrics.publish() {
            Ok(published) => published,
            Err(error) => {
                gate.abort();
                stop_all(&shutdown, threads);
                return Err(StartError::PublishMetrics(error));
            }
        };

        gate.release();
        Ok(RunningServer {
            address,
            _metrics: published_metrics,
            shutdown,
            threads,
            first_exit,
        })
    }

    pub fn run(self) -> Result<Infallible, RunError> {
        self.start()?.wait()
    }
}

impl RunningServer {
    pub fn local_address(&self) -> SocketAddr {
        self.address
    }

    pub fn wait(self) -> Result<Infallible, RunError> {
        let Self {
            address: _,
            _metrics,
            shutdown,
            threads,
            first_exit,
        } = self;
        let first = first_exit.recv().expect("每个核的线程退出时都报告缘由");
        stop_all(&shutdown, threads);
        Err(first)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartDecision {
    Release,
    Abort,
}

struct StartGate {
    decision: Mutex<Option<StartDecision>>,
    decided: Condvar,
}

impl StartGate {
    fn new() -> Self {
        Self {
            decision: Mutex::new(None),
            decided: Condvar::new(),
        }
    }

    fn wait(&self) -> StartDecision {
        let mut guard = self.decision.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(decision) = *guard {
                return decision;
            }
            guard = self.decided.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn release(&self) {
        self.set(StartDecision::Release);
    }

    fn abort(&self) {
        self.set(StartDecision::Abort);
    }

    fn set(&self, decision: StartDecision) {
        let mut guard = self.decision.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(decision);
        self.decided.notify_all();
    }
}

enum StartupOutcome {
    Ready,
    Failed(StartError),
}

struct StartupReport {
    core: CoreId,
    reports: mpsc::Sender<StartupOutcome>,
    sent: bool,
}

impl StartupReport {
    fn ready(mut self) {
        self.sent = true;
        let _ = self.reports.send(StartupOutcome::Ready);
    }

    fn failed(mut self, source: io::Error) {
        self.sent = true;
        let _ = self
            .reports
            .send(StartupOutcome::Failed(StartError::CoreSetup {
                core: self.core,
                source,
            }));
    }
}

impl Drop for StartupReport {
    fn drop(&mut self) {
        if !self.sent {
            let _ = self
                .reports
                .send(StartupOutcome::Failed(StartError::Panicked {
                    core: self.core,
                }));
        }
    }
}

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
            let _ = thread.join();
        }
    }
}

struct ExitReport {
    core: CoreId,
    exits: mpsc::Sender<RunError>,
    sent: bool,
}

impl ExitReport {
    fn send(mut self, error: RunError) {
        self.sent = true;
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

    use phantasm_cores::CoreId;

    use super::{CoreError, ExitReport, RunError, StartError, StartupOutcome, StartupReport};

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

    #[test]
    fn a_core_reports_its_startup_outcome_exactly_once() {
        let (reports, reported) = mpsc::channel();
        let ready = StartupReport {
            core: CoreId::new(0),
            reports: reports.clone(),
            sent: false,
        };
        ready.ready();

        let failed = StartupReport {
            core: CoreId::new(1),
            reports: reports.clone(),
            sent: false,
        };
        failed.failed(io::Error::other("建环失败"));

        let panicking = thread::spawn(move || {
            let _report = StartupReport {
                core: CoreId::new(2),
                reports,
                sent: false,
            };
            panic!("初始化 panic");
        });
        assert!(panicking.join().is_err());

        let outcomes: Vec<_> = reported.iter().collect();
        assert!(matches!(
            outcomes.as_slice(),
            [
                StartupOutcome::Ready,
                StartupOutcome::Failed(StartError::CoreSetup { core: failed_core, .. }),
                StartupOutcome::Failed(StartError::Panicked { core: panicked_core }),
            ] if *failed_core == CoreId::new(1) && *panicked_core == CoreId::new(2)
        ));
    }
}
