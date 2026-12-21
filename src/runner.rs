//! mock 任务的发送线程与运行状态。
//!
//! 每个运行中的任务对应一个 OS 线程：按固定节奏逐行发送数据文件中的报文，
//! 发到末尾后回到第一行循环。线程通过 Arc<AtomicBool> 接收停止指令，
//! 通过 Arc<Mutex<JobStatus>> 向界面汇报进度和日志。

use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use chrono::Local;

use crate::config::{BrokerKind, Connection, KafkaConfig, MockJob, RabbitMqConfig};
use crate::kafka;
use crate::rabbitmq::{self, QueueCheck};
use crate::util;

/// 运行日志最多保留的条数。
pub const MAX_LOG_LINES: usize = 200;
/// 停止 / 等待时轮询停止标志的周期。
const POLL: Duration = Duration::from_millis(50);
/// RabbitMQ 断线后，单条报文用于重连的总时间上限（与 Kafka 的 message.timeout.ms 一致）：
/// 短暂闪断在这段时间内重连成功就不记失败；超过后才把当前这条报文记为发送失败。
const RABBIT_RECONNECT_WINDOW: Duration = Duration::from_secs(5);
/// 重连窗口内两次尝试之间的间隔。
const RABBIT_RECONNECT_RETRY_DELAY: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Info,
    Success,
    Error,
}

#[derive(Debug, Clone)]
pub struct LogLine {
    pub time: String,
    pub level: Level,
    pub message: String,
}

/// 任务运行状态（线程写、界面读）。
#[derive(Debug, Clone, Default)]
pub struct JobStatus {
    /// 线程是否仍在运行
    pub running: bool,
    /// 是否因致命错误（连不上、配置错误）而停止
    pub fatal: bool,
    pub sent: u64,
    pub failed: u64,
    pub total_lines: usize,
    /// 下一条要发送的行下标（从 0 开始）
    pub next_line: usize,
    /// 当前是第几轮循环（从 1 开始）
    pub round: u64,
    pub last_message: Option<String>,
    pub last_error: Option<String>,
    pub started_at: Option<SystemTime>,
    pub finished_at: Option<SystemTime>,
    pub last_sent_at: Option<SystemTime>,
    pub last_failed_at: Option<SystemTime>,
    pub log: VecDeque<LogLine>,
}

type Shared = Arc<Mutex<JobStatus>>;

/// 运行中任务的句柄。drop 时会自动通知线程停止。
pub struct JobHandle {
    stop: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
    status: Shared,
    thread: Option<JoinHandle<()>>,
}

impl JobHandle {
    /// 构造一个“启动失败”的占位句柄（没有线程），便于界面展示失败原因。
    pub fn failed(message: String) -> JobHandle {
        let mut status = JobStatus {
            fatal: true,
            last_error: Some(message.clone()),
            finished_at: Some(SystemTime::now()),
            ..Default::default()
        };
        status.log.push_back(LogLine {
            time: now_str(),
            level: Level::Error,
            message,
        });
        JobHandle {
            stop: Arc::new(AtomicBool::new(true)),
            done: Arc::new(AtomicBool::new(true)),
            status: Arc::new(Mutex::new(status)),
            thread: None,
        }
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    /// 线程是否尚未结束（stop 之后到真正退出可能还需要数十毫秒到数秒）。
    pub fn is_running(&self) -> bool {
        !self.done.load(Ordering::SeqCst)
    }

    pub fn snapshot(&self) -> JobStatus {
        match self.status.lock() {
            Ok(s) => s.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    /// 阻塞等待线程结束。
    pub fn join(&mut self) {
        self.stop();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for JobHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

fn now_str() -> String {
    Local::now().format("%H:%M:%S%.3f").to_string()
}

fn log(status: &Shared, level: Level, message: impl Into<String>) {
    if let Ok(mut s) = status.lock() {
        while s.log.len() >= MAX_LOG_LINES {
            s.log.pop_front();
        }
        s.log.push_back(LogLine {
            time: now_str(),
            level,
            message: message.into(),
        });
    }
}

fn fail(status: &Shared, message: String) {
    if let Ok(mut s) = status.lock() {
        s.fatal = true;
        s.last_error = Some(message.clone());
        s.finished_at = Some(SystemTime::now());
    }
    log(status, Level::Error, message);
}

/// 读取数据文件：UTF-8（有 BOM 会去掉，非法字节替换为替换符），每行一条报文，
/// 忽略空行与行尾空白。
pub fn load_lines(path: &Path) -> Result<Vec<String>, String> {
    let bytes = fs::read(path)
        .map_err(|e| format!("读取数据文件失败（{}）：{e}", path.display()))?;
    let text = String::from_utf8_lossy(&bytes);
    let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
    let lines: Vec<String> = text
        .lines()
        .map(|l| l.trim_end())
        .filter(|l| !l.is_empty())
        .map(str::to_owned)
        .collect();
    if lines.is_empty() {
        return Err(format!(
            "数据文件中没有有效报文（{}）",
            path.display()
        ));
    }
    Ok(lines)
}

/// 启动一个发送线程。会先同步校验数据文件与发送目标（Kafka topic / RabbitMQ routing key），
/// 校验失败直接返回错误。
pub fn spawn(job: MockJob, conn: Connection) -> Result<JobHandle, String> {
    if job.topic.trim().is_empty() {
        return Err(format!(
            "任务「{}」的 {} 不能为空",
            job.name,
            conn.kind.target_label()
        ));
    }
    if job.data_file.trim().is_empty() {
        return Err(format!("任务「{}」尚未指定数据文件", job.name));
    }
    let lines = load_lines(Path::new(&job.data_file))?;
    let transport = make_transport(&job, &conn);

    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let status: Shared = Arc::new(Mutex::new(JobStatus {
        running: true,
        total_lines: lines.len(),
        round: 1,
        ..Default::default()
    }));

    let thread_stop = stop.clone();
    let thread_done = done.clone();
    let thread_status = status.clone();
    let interval = Duration::from_millis(job.interval.millis());
    let thread = thread::Builder::new()
        .name(format!("job-{}", job.name))
        .spawn(move || {
            run(&lines, transport, interval, &thread_stop, &thread_status);
            if let Ok(mut s) = thread_status.lock() {
                s.running = false;
            }
            thread_done.store(true, Ordering::SeqCst);
        })
        .map_err(|e| format!("无法创建发送线程：{e}"))?;

    Ok(JobHandle {
        stop,
        done,
        status,
        thread: Some(thread),
    })
}

/// 发送通道的抽象：Kafka 与 RabbitMQ 各实现一份，`run` 的循环节奏、日志与统计与具体 MQ 无关。
trait Transport: Send {
    /// 「已连接，开始向…发送」一句里嵌入的目标描述，自带前导空格，例如 " topic「orders」"
    fn destination(&self) -> String;
    /// 建立连接；失败返回导致任务停止的错误。进度 / 警告通过 `emit` 写入运行日志。
    fn connect(&mut self, emit: &dyn Fn(Level, String)) -> Result<(), String>;
    /// 同步发送一条报文，成功返回写入日志的回执（例如 "orders[0] offset=12"）。
    fn send(&mut self, emit: &dyn Fn(Level, String), payload: &[u8]) -> Result<String, String>;
    /// 停止时收尾：等待在途报文、关闭连接。
    fn finish(&mut self);
}

/// 按任务所属连接的 MQ 类型创建发送通道。
fn make_transport(job: &MockJob, conn: &Connection) -> Box<dyn Transport> {
    match conn.kind {
        BrokerKind::Kafka => Box::new(KafkaTransport {
            kafka: conn.kafka.clone(),
            topic: job.topic.trim().to_owned(),
            producer: None,
        }),
        BrokerKind::RabbitMq => Box::new(RabbitTransport {
            cfg: conn.rabbitmq.clone(),
            exchange: job.exchange.trim().to_owned(),
            routing_key: job.topic.trim().to_owned(),
            auto_declare: job.auto_declare,
            publisher: None,
        }),
    }
}

/// Kafka：acks=all 的同步生产者，每条报文等 broker 确认后才计时下一条。
struct KafkaTransport {
    kafka: KafkaConfig,
    topic: String,
    producer: Option<kafka::SyncProducer>,
}

impl Transport for KafkaTransport {
    fn destination(&self) -> String {
        format!(" topic「{}」", self.topic)
    }

    fn connect(&mut self, emit: &dyn Fn(Level, String)) -> Result<(), String> {
        emit(
            Level::Info,
            format!(
                "正在连接 {}（{}）…",
                self.kafka.brokers,
                self.kafka.security_protocol.short_label()
            ),
        );
        let producer = kafka::SyncProducer::create(&self.kafka)?;
        // 预取元数据：验证连通性；topic 尚不存在时交给发送阶段自动创建
        match producer.fetch_metadata(&self.topic, Duration::from_secs(10)) {
            Ok(_) => {}
            Err(e) if kafka::is_unknown_topic(&e) => {
                emit(
                    Level::Info,
                    format!("topic「{}」尚不存在，发送时将尝试自动创建", self.topic),
                );
            }
            Err(e) => {
                return Err(format!(
                    "无法连接 Kafka 或获取 topic「{}」的元数据，请检查地址、网络，或集群是否允许自动创建 topic：{e}",
                    self.topic
                ))
            }
        }
        self.producer = Some(producer);
        Ok(())
    }

    fn send(&mut self, _emit: &dyn Fn(Level, String), payload: &[u8]) -> Result<String, String> {
        let producer = self
            .producer
            .as_mut()
            .ok_or_else(|| "Kafka 生产者尚未创建".to_owned())?;
        match producer.send_sync(&self.topic, payload) {
            Ok((partition, offset)) => Ok(format!("{}[{partition}] offset={offset}", self.topic)),
            Err(e) => Err(e),
        }
    }

    fn finish(&mut self) {
        if let Some(p) = &self.producer {
            p.flush(Duration::from_secs(5));
        }
    }
}

/// RabbitMQ：confirm 模式的 channel，每条报文等 broker ack；mandatory，无法路由记为失败。
struct RabbitTransport {
    cfg: RabbitMqConfig,
    exchange: String,
    routing_key: String,
    auto_declare: bool,
    publisher: Option<rabbitmq::Publisher>,
}

impl Transport for RabbitTransport {
    fn destination(&self) -> String {
        if self.exchange.is_empty() {
            format!(" routing key「{}」（默认交换机）", self.routing_key)
        } else {
            format!(
                " exchange「{}」→ routing key「{}」",
                self.exchange, self.routing_key
            )
        }
    }

    fn connect(&mut self, emit: &dyn Fn(Level, String)) -> Result<(), String> {
        emit(
            Level::Info,
            format!("正在连接 {}…", self.cfg.endpoint()),
        );
        let mut publisher = rabbitmq::Publisher::connect(
            &self.cfg,
            &self.exchange,
            &self.routing_key,
            self.auto_declare,
            Duration::from_secs(10),
        )?;
        match publisher.ensure_queue() {
            Ok(QueueCheck::Skipped) => {}
            Ok(QueueCheck::Exists) => {
                emit(
                    Level::Info,
                    format!("队列「{}」已存在", self.routing_key),
                );
            }
            Ok(QueueCheck::Declared) => {
                emit(
                    Level::Success,
                    format!(
                        "队列「{}」不存在，已自动声明为持久化队列",
                        self.routing_key
                    ),
                );
            }
            Ok(QueueCheck::ParamsMismatch) => {
                emit(
                    Level::Info,
                    format!(
                        "注意：队列「{}」已存在，但持久化等参数与默认声明不一致，按现有队列发送",
                        self.routing_key
                    ),
                );
            }
            Err(e) => return Err(e),
        }
        self.publisher = Some(publisher);
        Ok(())
    }

    fn send(&mut self, emit: &dyn Fn(Level, String), payload: &[u8]) -> Result<String, String> {
        let publisher = self
            .publisher
            .as_mut()
            .ok_or_else(|| "RabbitMQ 连接尚未建立".to_owned())?;
        if !publisher.is_connected() {
            // broker 重启 / 网络闪断：按原参数重连，并重新检查目标队列。
            // 在重连窗口内反复尝试（broker 重启通常只需几秒），避免每个 tick 都记一条失败
            emit(
                Level::Info,
                "与 RabbitMQ 的连接已断开，正在重连…".to_owned(),
            );
            let deadline = Instant::now() + RABBIT_RECONNECT_WINDOW;
            // 只有窗口内一直失败才会带着最后一次的错误跳出循环；只要有一次成功就算重连成功
            let mut failure: Option<String> = None;
            loop {
                match publisher
                    .reconnect()
                    .and_then(|_| publisher.ensure_queue().map(|_| ()))
                {
                    Ok(()) => break,
                    Err(e) => {
                        if Instant::now() >= deadline {
                            failure = Some(e);
                            break;
                        }
                        thread::sleep(RABBIT_RECONNECT_RETRY_DELAY);
                    }
                }
            }
            match failure {
                None => emit(Level::Success, "已重新连接 RabbitMQ".to_owned()),
                Some(e) => return Err(format!("重连失败：{e}")),
            }
        }
        publisher.send(payload)
    }

    fn finish(&mut self) {
        if let Some(p) = self.publisher.as_mut() {
            p.shutdown();
        }
    }
}

fn run(
    lines: &[String],
    mut transport: Box<dyn Transport>,
    interval: Duration,
    stop: &AtomicBool,
    status: &Shared,
) {
    let emit = |level: Level, msg: String| log(status, level, msg);
    if let Err(e) = transport.connect(&emit) {
        return fail(status, e);
    }
    if stop.load(Ordering::SeqCst) {
        transport.finish();
        if let Ok(mut s) = status.lock() {
            s.finished_at = Some(SystemTime::now());
        }
        log(status, Level::Info, "已取消启动");
        return;
    }

    if let Ok(mut s) = status.lock() {
        s.started_at = Some(SystemTime::now());
    }
    log(
        status,
        Level::Success,
        format!(
            "已连接，开始向{}发送：共 {} 行，间隔 {} ms，按行循环",
            transport.destination(),
            lines.len(),
            interval.as_millis()
        ),
    );

    let mut next_tick = Instant::now();
    let mut idx = 0usize;
    while !stop.load(Ordering::SeqCst) {
        let mut round_done: Option<u64> = None;
        let line = &lines[idx];
        let outcome = transport.send(&emit, line.as_bytes());
        let now = SystemTime::now();
        match outcome {
            Ok(receipt) => {
                let mut milestone = None;
                if let Ok(mut s) = status.lock() {
                    s.sent += 1;
                    s.last_message = Some(util::preview(line, 200));
                    s.last_sent_at = Some(now);
                    if s.sent % 100 == 0 {
                        milestone = Some((s.sent, s.round));
                    }
                }
                log(
                    status,
                    Level::Success,
                    format!("第 {} 行 → {receipt}：{}", idx + 1, util::preview(line, 80)),
                );
                if let Some((sent, round)) = milestone {
                    log(status, Level::Info, format!("已发送 {sent} 条（第 {round} 轮）"));
                }
            }
            Err(e) => {
                if let Ok(mut s) = status.lock() {
                    s.failed += 1;
                    s.last_error = Some(e.clone());
                    s.last_failed_at = Some(now);
                }
                log(
                    status,
                    Level::Error,
                    format!("发送第 {} 行失败：{e}", idx + 1),
                );
            }
        }

        idx += 1;
        if idx >= lines.len() {
            idx = 0;
            if let Ok(mut s) = status.lock() {
                s.round += 1;
                round_done = Some(s.round);
            }
        }
        if let Some(round) = round_done {
            log(
                status,
                Level::Info,
                format!("第 {round} 轮发送完成，回到第一行继续循环"),
            );
        }
        if let Ok(mut s) = status.lock() {
            s.next_line = idx;
        }

        // 固定节奏：以上一次计划时刻为基准推进；若因发送阻塞而落后，则从当前时间重新计时
        next_tick += interval;
        let now = Instant::now();
        if next_tick <= now {
            next_tick = now + interval;
        }
        while !stop.load(Ordering::SeqCst) {
            let now = Instant::now();
            if now >= next_tick {
                break;
            }
            thread::sleep((next_tick - now).min(POLL));
        }
    }

    log(status, Level::Info, "收到停止指令，正在等待尚未确认的报文…");
    transport.finish();
    let (sent, failed) = match status.lock() {
        Ok(s) => (s.sent, s.failed),
        Err(p) => {
            let s = p.into_inner();
            (s.sent, s.failed)
        }
    };
    if let Ok(mut s) = status.lock() {
        s.finished_at = Some(SystemTime::now());
    }
    log(
        status,
        Level::Success,
        format!("已停止：共发送 {sent} 条，失败 {failed} 条"),
    );
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::config::{BrokerKind, Interval, KafkaConfig, SecurityProtocol};

    fn temp_file(name: &str, content: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mq-mock-hub-runner-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    fn conn() -> Connection {
        Connection {
            id: "c1".to_owned(),
            name: "test".to_owned(),
            kind: BrokerKind::Kafka,
            kafka: KafkaConfig {
                brokers: "localhost:9092".to_owned(),
                security_protocol: SecurityProtocol::Plaintext,
                sasl: None,
            },
            rabbitmq: RabbitMqConfig::default(),
        }
    }

    fn job(topic: &str, data_file: &str) -> MockJob {
        MockJob {
            id: "j1".to_owned(),
            name: "测试任务".to_owned(),
            connection_id: "c1".to_owned(),
            data_file: data_file.to_owned(),
            topic: topic.to_owned(),
            exchange: String::new(),
            auto_declare: true,
            interval: Interval::OneSecond,
            auto_start: false,
        }
    }

    #[test]
    fn load_lines_handles_bom_crlf_and_blank_lines() {
        let path = temp_file("lines.txt", "\u{feff}{\"a\":1}\r\n\r\n   \n{\"b\":2}  \n{\"c\":3}");
        let lines = load_lines(&path).unwrap();
        assert_eq!(lines, vec!["{\"a\":1}", "{\"b\":2}", "{\"c\":3}"]);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn load_lines_rejects_empty_and_missing_files() {
        let path = temp_file("empty.txt", " \n\n");
        let err = load_lines(&path).unwrap_err();
        assert!(err.contains("没有有效报文"), "{err}");
        let _ = std::fs::remove_file(&path);

        let missing = std::env::temp_dir().join("mq-mock-hub-does-not-exist.txt");
        let err = load_lines(&missing).unwrap_err();
        assert!(err.contains("读取数据文件失败"), "{err}");
    }

    #[test]
    fn spawn_validates_topic_and_file() {
        let err = spawn(job("   ", "x.txt"), conn()).err().unwrap();
        assert!(err.contains("Topic"), "{err}");

        let err = spawn(job("t", ""), conn()).err().unwrap();
        assert!(err.contains("数据文件"), "{err}");

        let missing = std::env::temp_dir().join("mq-mock-hub-does-not-exist.txt");
        let err = spawn(job("t", missing.to_str().unwrap()), conn()).err().unwrap();
        assert!(err.contains("读取数据文件失败"), "{err}");
    }

    #[test]
    fn spawn_validates_rabbitmq_routing_key() {
        let mut conn = conn();
        conn.kind = BrokerKind::RabbitMq;
        let err = spawn(job("   ", "x.txt"), conn.clone()).err().unwrap();
        assert!(err.contains("Routing Key"), "{err}");
        assert!(!err.contains("Topic"), "{err}");
    }

    #[test]
    fn transport_destination_describes_target() {
        let mut j = job("orders", "x.txt");
        let kafka = make_transport(&j, &conn());
        assert_eq!(kafka.destination(), " topic「orders」");

        let mut conn = conn();
        conn.kind = BrokerKind::RabbitMq;
        let rabbit = make_transport(&j, &conn);
        assert_eq!(rabbit.destination(), " routing key「orders」（默认交换机）");

        j.exchange = " orders.direct ".to_owned();
        let rabbit = make_transport(&j, &conn);
        assert_eq!(rabbit.destination(), " exchange「orders.direct」→ routing key「orders」");
    }

    #[test]
    fn failed_handle_reports_error() {
        let handle = JobHandle::failed("boom".to_owned());
        assert!(!handle.is_running());
        let s = handle.snapshot();
        assert!(s.fatal);
        assert_eq!(s.last_error.as_deref(), Some("boom"));
        assert_eq!(s.log.len(), 1);
        assert_eq!(s.log[0].level, Level::Error);
    }
}
