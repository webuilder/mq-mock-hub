//! 端到端测试：需要本地 RabbitMQ（docker compose up -d 会同时启动 Kafka 和 RabbitMQ，
//! 或者 `docker run -d -p 5672:5672 -p 15672:15672 rabbitmq:3-management`）。
//!
//! 运行：cargo test --test rabbitmq_roundtrip -- --ignored --nocapture
//! 可用环境变量 RABBITMQ_HOST / RABBITMQ_PORT / RABBITMQ_USER / RABBITMQ_PASSWORD / RABBITMQ_VHOST
//! 指定连接参数（默认 localhost:5672，guest/guest，vhost "/"）；
//! 管理接口不在默认的 http://<host>:15672 时，用 RABBITMQ_MANAGEMENT_URL 指定（例如本机已装有
//! RabbitMQ、Docker 容器映射到了别的端口：`docker run -d -p 5673:5672 -p 15673:15672 rabbitmq:3-management`，
//! 然后 `$env:RABBITMQ_PORT=5673; $env:RABBITMQ_MANAGEMENT_URL="http://localhost:15673"`）。

use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use lapin::options::{
    BasicAckOptions, BasicGetOptions, ExchangeDeclareOptions, ExchangeDeleteOptions, QueueBindOptions,
    QueueDeclareOptions, QueueDeleteOptions,
};
use lapin::types::FieldTable;
use lapin::{Channel, ConnectionProperties, ExchangeKind};

use mq_mock_hub::config::{BrokerKind, Connection, Interval, MockJob, RabbitMqConfig};
use mq_mock_hub::rabbitmq;
use mq_mock_hub::runner;

/// 所有测试共用同一个 broker，而重启测试会让其它测试的连接中断，因此串行执行。
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty()).unwrap_or_else(|| default.to_owned())
}

fn rabbit_config() -> RabbitMqConfig {
    RabbitMqConfig {
        host: env_or("RABBITMQ_HOST", "localhost"),
        port: env_or("RABBITMQ_PORT", "5672").parse().unwrap_or(5672),
        username: env_or("RABBITMQ_USER", "guest"),
        password: env_or("RABBITMQ_PASSWORD", "guest"),
        virtual_host: env_or("RABBITMQ_VHOST", "/"),
        management_url: env_or("RABBITMQ_MANAGEMENT_URL", ""),
        ..Default::default()
    }
}

fn connection(cfg: &RabbitMqConfig) -> Connection {
    Connection {
        id: "conn-1".to_owned(),
        name: "rabbitmq test".to_owned(),
        kind: BrokerKind::RabbitMq,
        kafka: Default::default(),
        rabbitmq: cfg.clone(),
    }
}

/// 跑一个任务指定时长后停止，返回 (状态, 实际发送条数)
fn run_job(job: MockJob, conn: Connection, millis: u64) -> mq_mock_hub::runner::JobStatus {
    let handle = runner::spawn(job, conn).expect("spawn job");
    std::thread::sleep(Duration::from_millis(millis));
    handle.stop();
    let deadline = Instant::now() + Duration::from_secs(20);
    while handle.is_running() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(!handle.is_running(), "job thread did not stop");
    handle.snapshot()
}

/// 用被测模块同一套 URI 规则建一条独立连接，供测试读取队列
fn connect(rt: &tokio::runtime::Runtime, cfg: &RabbitMqConfig) -> (lapin::Connection, Channel) {
    let amqp = rt
        .block_on(lapin::Connection::connect_uri(
            rabbitmq::amqp_uri(cfg),
            ConnectionProperties::default(),
        ))
        .expect("connect rabbitmq");
    let channel = rt.block_on(amqp.create_channel()).expect("create channel");
    (amqp, channel)
}

/// 用 basic_get 把队列里的报文全部取出来（自动 ack），返回 (内容, exchange, routing_key, delivery_mode)
async fn drain(channel: &Channel, queue: &str, expected: usize) -> Vec<(String, String, String, Option<u8>)> {
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while got.len() < expected && Instant::now() < deadline {
        match channel.basic_get(queue.into(), BasicGetOptions::default()).await {
            Ok(Some(msg)) => {
                let d = msg.delivery;
                channel.basic_ack(d.delivery_tag, BasicAckOptions::default()).await.expect("ack");
                got.push((
                    String::from_utf8_lossy(&d.data).to_string(),
                    d.exchange.to_string(),
                    d.routing_key.to_string(),
                    *d.properties.delivery_mode(),
                ));
            }
            Ok(None) => tokio::time::sleep(Duration::from_millis(100)).await,
            Err(e) => panic!("basic_get failed: {e}"),
        }
    }
    got
}

fn verify_order(got: &[(String, String, String, Option<u8>)], lines: &[String]) {
    for (i, (text, _, _, mode)) in got.iter().enumerate() {
        assert_eq!(text, &lines[i % lines.len()], "mismatch at index {i}");
        assert_eq!(*mode, Some(2), "message {i} should be persistent (delivery_mode 2)");
    }
}

/// 默认交换机：Routing Key 即队列名；队列不存在时由任务自动声明（持久化）。
#[test]
#[ignore]
fn rabbitmq_default_exchange_roundtrip() {
    let _serial = serial();
    let cfg = rabbit_config();
    let conn = connection(&cfg);
    let queue = format!("mq-mock-hub-test-{}", std::process::id());
    let data_file = concat!(env!("CARGO_MANIFEST_DIR"), "/sample-data/orders.txt");

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("build runtime");
    let (amqp, channel) = connect(&rt, &cfg);

    // 从干净状态开始：先删掉可能残留的同名队列，这样发送时的"自动声明"才会真正创建它
    rt.block_on(channel.queue_delete(queue.clone().into(), QueueDeleteOptions::default())).expect("delete stale queue");
    // 删除后队列确实不存在了
    let exists = rt.block_on(channel.queue_declare(queue.clone().into(), QueueDeclareOptions { passive: true, ..Default::default() }, FieldTable::default()));
    assert!(exists.is_err(), "queue should not exist before the job runs");
    // 被动声明不存在的队列会让 broker 以 404 关闭当前 channel，读消息前重新开一个
    let channel = rt.block_on(amqp.create_channel()).expect("recreate channel");

    let job = MockJob {
        id: "job-1".to_owned(),
        name: "roundtrip".to_owned(),
        connection_id: conn.id.clone(),
        data_file: data_file.to_owned(),
        topic: queue.clone(),
        exchange: String::new(),
        auto_declare: true,
        interval: Interval::HalfSecond,
        auto_start: false,
    };
    let status = run_job(job, conn, 3300);
    eprintln!(
        "status: sent={} failed={} round={} next_line={}",
        status.sent, status.failed, status.round, status.next_line
    );
    assert!(!status.fatal, "fatal: {:?}", status.last_error);
    assert_eq!(status.failed, 0, "some messages failed: {:?}", status.last_error);
    assert!(status.sent >= 5, "expected at least 5 sends in 3.3s, got {}", status.sent);
    assert!(
        status.log.iter().any(|l| l.message.contains("自动声明")),
        "expected a log line about auto-declaring the queue, got: {:?}",
        status.log.iter().map(|l| &l.message).collect::<Vec<_>>()
    );

    let lines = runner::load_lines(Path::new(data_file)).expect("load lines");
    let expected = status.sent as usize;
    let got = rt.block_on(drain(&channel, &queue, expected));
    assert_eq!(got.len(), expected, "got {} of {} messages", got.len(), expected);
    for (_, exchange, rk, _) in &got {
        assert_eq!(exchange, "", "default exchange must be used");
        assert_eq!(rk, &queue, "routing key must be the queue name");
    }
    verify_order(&got, &lines);

    rt.block_on(channel.queue_delete(queue.clone().into(), QueueDeleteOptions::default())).expect("delete queue");
    rt.block_on(amqp.close(200, "bye".into())).expect("close");
    eprintln!("roundtrip OK: {expected} messages verified in order (default exchange, auto-declared queue)");
}

/// 自定义交换机：任务只管往 exchange 发，绑定关系由使用者提前建好；队列不会被自动声明。
#[test]
#[ignore]
fn rabbitmq_custom_exchange_roundtrip() {
    let _serial = serial();
    let cfg = rabbit_config();
    let conn = connection(&cfg);
    let pid = std::process::id();
    let exchange = format!("mq-mock-hub-test-xch-{pid}");
    let queue = format!("mq-mock-hub-test-q-{pid}");
    let routing_key = "orders";
    let data_file = concat!(env!("CARGO_MANIFEST_DIR"), "/sample-data/orders.txt");

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("build runtime");
    let (amqp, channel) = connect(&rt, &cfg);
    rt.block_on(channel.exchange_declare(
        exchange.clone().into(),
        ExchangeKind::Direct,
        ExchangeDeclareOptions::default(),
        FieldTable::default(),
    ))
    .expect("declare exchange");
    rt.block_on(channel.queue_declare(
        queue.clone().into(),
        QueueDeclareOptions::default(),
        FieldTable::default(),
    ))
    .expect("declare queue");
    rt.block_on(channel.queue_bind(
        queue.clone().into(),
        exchange.clone().into(),
        routing_key.into(),
        QueueBindOptions::default(),
        FieldTable::default(),
    ))
    .expect("bind queue");

    let job = MockJob {
        id: "job-2".to_owned(),
        name: "exchange roundtrip".to_owned(),
        connection_id: conn.id.clone(),
        data_file: data_file.to_owned(),
        topic: routing_key.to_owned(),
        exchange: exchange.clone(),
        auto_declare: false,
        interval: Interval::HalfSecond,
        auto_start: false,
    };
    let status = run_job(job, conn, 3300);
    eprintln!(
        "status: sent={} failed={} round={} next_line={}",
        status.sent, status.failed, status.round, status.next_line
    );
    assert!(!status.fatal, "fatal: {:?}", status.last_error);
    assert_eq!(status.failed, 0, "some messages failed: {:?}", status.last_error);
    assert!(status.sent >= 5, "expected at least 5 sends in 3.3s, got {}", status.sent);

    let lines = runner::load_lines(Path::new(data_file)).expect("load lines");
    let expected = status.sent as usize;
    let got = rt.block_on(drain(&channel, &queue, expected));
    assert_eq!(got.len(), expected, "got {} of {} messages", got.len(), expected);
    for (_, ex, rk, _) in &got {
        assert_eq!(ex, &exchange, "custom exchange must be used");
        assert_eq!(rk, routing_key, "routing key must be preserved");
    }
    verify_order(&got, &lines);

    rt.block_on(channel.queue_delete(queue.clone().into(), QueueDeleteOptions::default())).expect("delete queue");
    rt.block_on(channel.exchange_delete(exchange.clone().into(), ExchangeDeleteOptions::default()))
        .expect("delete exchange");
    rt.block_on(amqp.close(200, "bye".into())).expect("close");
    eprintln!("roundtrip OK: {expected} messages verified in order (custom exchange)");
}

/// 管理接口（rabbitmq_management 插件）可用时，能列出指定 vhost 下的队列，probe 结果里也带队列列表。
#[test]
#[ignore]
fn management_api_lists_queues() {
    let _serial = serial();
    let cfg = rabbit_config();
    let pid = std::process::id();
    let queue = format!("mq-mock-hub-test-mgmt-{pid}");

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("build runtime");
    let (amqp, channel) = connect(&rt, &cfg);
    rt.block_on(channel.queue_declare(
        queue.clone().into(),
        QueueDeclareOptions::default(),
        FieldTable::default(),
    ))
    .expect("declare queue");

    let timeout = Duration::from_secs(10);
    let queues = rabbitmq::list_queues(&cfg, timeout).expect("list queues via management api");
    assert!(queues.contains(&queue), "queue list should contain {queue}: {queues:?}");
    assert!(queues.windows(2).all(|w| w[0] <= w[1]), "queues should be sorted");

    let info = rabbitmq::probe(&cfg, timeout).expect("probe");
    assert_eq!(info.kind, BrokerKind::RabbitMq);
    assert!(info.targets.contains(&queue));
    assert!(info.hint.is_none(), "management api is available, hint should be empty: {:?}", info.hint);
    eprintln!("probe: {}", info.summary());

    rt.block_on(channel.queue_delete(queue.clone().into(), QueueDeleteOptions::default())).expect("delete queue");
    rt.block_on(amqp.close(200, "bye".into())).expect("close");
}

/// 队列已存在且关闭「自动声明」：直接使用现有队列（非持久化也不会被改动），日志提示"已存在"。
#[test]
#[ignore]
fn rabbitmq_existing_queue_without_auto_declare() {
    let _serial = serial();
    let cfg = rabbit_config();
    let conn = connection(&cfg);
    let pid = std::process::id();
    let queue = format!("mq-mock-hub-test-existing-{pid}");
    let data_file = concat!(env!("CARGO_MANIFEST_DIR"), "/sample-data/orders.txt");

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("build runtime");
    let (amqp, channel) = connect(&rt, &cfg);
    rt.block_on(channel.queue_declare(
        queue.clone().into(),
        QueueDeclareOptions::default(),
        FieldTable::default(),
    ))
    .expect("declare queue");

    let job = MockJob {
        id: "job-3".to_owned(),
        name: "existing queue".to_owned(),
        connection_id: conn.id.clone(),
        data_file: data_file.to_owned(),
        topic: queue.clone(),
        exchange: String::new(),
        auto_declare: false,
        interval: Interval::HalfSecond,
        auto_start: false,
    };
    let status = run_job(job, conn, 1300);
    assert!(!status.fatal, "fatal: {:?}", status.last_error);
    assert_eq!(status.failed, 0, "some messages failed: {:?}", status.last_error);
    assert!(status.sent >= 2, "expected at least 2 sends in 1.3s, got {}", status.sent);
    assert!(
        status.log.iter().any(|l| l.message.contains("已存在")),
        "expected a log line about the existing queue, got: {:?}",
        status.log.iter().map(|l| &l.message).collect::<Vec<_>>()
    );

    let lines = runner::load_lines(Path::new(data_file)).expect("load lines");
    let expected = status.sent as usize;
    let got = rt.block_on(drain(&channel, &queue, expected));
    assert_eq!(got.len(), expected, "got {} of {} messages", got.len(), expected);
    verify_order(&got, &lines);

    rt.block_on(channel.queue_delete(queue.clone().into(), QueueDeleteOptions::default())).expect("delete queue");
    rt.block_on(amqp.close(200, "bye".into())).expect("close");
    eprintln!("roundtrip OK: {expected} messages verified (existing queue, auto-declare off)");
}

/// 队列不存在且关闭「自动声明」：任务启动即失败并给出明确提示，不会发出任何报文。
#[test]
#[ignore]
fn rabbitmq_missing_queue_without_auto_declare_fails_fast() {
    let _serial = serial();
    let cfg = rabbit_config();
    let conn = connection(&cfg);
    let pid = std::process::id();
    let queue = format!("mq-mock-hub-test-missing-{pid}");
    let data_file = concat!(env!("CARGO_MANIFEST_DIR"), "/sample-data/orders.txt");

    let job = MockJob {
        id: "job-4".to_owned(),
        name: "missing queue".to_owned(),
        connection_id: conn.id.clone(),
        data_file: data_file.to_owned(),
        topic: queue.clone(),
        exchange: String::new(),
        auto_declare: false,
        interval: Interval::HalfSecond,
        auto_start: false,
    };
    let status = run_job(job, conn, 1500);
    assert!(
        status.fatal,
        "expected the job to fail fast, log: {:?}",
        status.log.iter().map(|l| &l.message).collect::<Vec<_>>()
    );
    assert_eq!(status.sent, 0, "nothing should be sent when the queue is missing");
    let err = status.last_error.expect("expected an error");
    assert!(
        err.contains(&queue) && err.contains("自动声明队列"),
        "error should name the queue and mention the auto-declare option: {err}"
    );
    eprintln!("fails fast OK: {err}");
}

/// broker 重启后任务自动重连并继续发送。需要能重启 RabbitMQ 的 Docker 容器：
/// 设置 RABBITMQ_DOCKER_CONTAINER=<容器名>（未设置时直接跳过）。
#[test]
#[ignore]
fn rabbitmq_recovers_after_broker_restart() {
    let _serial = serial();
    let Ok(container) = std::env::var("RABBITMQ_DOCKER_CONTAINER") else {
        eprintln!("RABBITMQ_DOCKER_CONTAINER not set, skipping");
        return;
    };
    let cfg = rabbit_config();
    let conn = connection(&cfg);
    let pid = std::process::id();
    let queue = format!("mq-mock-hub-test-restart-{pid}");
    let data_file = concat!(env!("CARGO_MANIFEST_DIR"), "/sample-data/orders.txt");

    let job = MockJob {
        id: "job-5".to_owned(),
        name: "restart".to_owned(),
        connection_id: conn.id.clone(),
        data_file: data_file.to_owned(),
        topic: queue.clone(),
        exchange: String::new(),
        auto_declare: true,
        interval: Interval::HalfSecond,
        auto_start: false,
    };
    let handle = runner::spawn(job, conn).expect("spawn job");
    std::thread::sleep(Duration::from_millis(1500));
    let before = handle.snapshot();
    assert!(!before.fatal, "job failed before restart: {:?}", before.last_error);
    assert!(before.sent >= 1, "expected at least one send before the restart");

    let out = std::process::Command::new("docker")
        .args(["restart", &container])
        .output()
        .expect("run docker restart");
    assert!(
        out.status.success(),
        "docker restart failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 等任务自行重连并继续发送
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut recovered = false;
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(500));
        let current = handle.snapshot();
        if current.fatal {
            break;
        }
        if current.sent >= before.sent + 3
            && current.log.iter().any(|l| l.message.contains("已重新连接"))
        {
            recovered = true;
            break;
        }
    }
    handle.stop();
    let stop_deadline = Instant::now() + Duration::from_secs(20);
    while handle.is_running() && Instant::now() < stop_deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(!handle.is_running(), "job thread did not stop");
    let status = handle.snapshot();
    assert!(
        recovered,
        "job did not recover after the broker restart: fatal={} sent={} failed={} error={:?} log={:?}",
        status.fatal,
        status.sent,
        status.failed,
        status.last_error,
        status.log.iter().map(|l| &l.message).collect::<Vec<_>>()
    );
    assert!(
        status.failed <= 3,
        "expected at most a few failed sends during the restart, got {}: {:?}",
        status.failed,
        status.log.iter().filter(|l| l.level == mq_mock_hub::runner::Level::Error).map(|l| &l.message).collect::<Vec<_>>()
    );
    eprintln!(
        "recover OK: sent before={} after={} failed={} log tail={:?}",
        before.sent,
        status.sent,
        status.failed,
        status.log.iter().rev().take(6).rev().map(|l| &l.message).collect::<Vec<_>>()
    );

    // 清理任务自动声明的队列
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("build runtime");
    let (amqp, channel) = connect(&rt, &cfg);
    let _ = rt.block_on(channel.queue_delete(queue.clone().into(), QueueDeleteOptions::default()));
    let _ = rt.block_on(amqp.close(200, "bye".into()));
}
