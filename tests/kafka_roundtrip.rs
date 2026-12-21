//! 端到端测试：需要本地 Kafka（docker compose up -d）。
//!
//! 运行：cargo test --test kafka_roundtrip -- --ignored --nocapture
//! 可用环境变量 KAFKA_BROKERS 指定地址（默认 localhost:9092）。

use std::path::Path;
use std::time::{Duration, Instant};

use rdkafka::consumer::Consumer;
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};

use mq_mock_hub::config::{BrokerKind, Connection, Interval, KafkaConfig, MockJob, SecurityProtocol};
use mq_mock_hub::runner;

#[test]
#[ignore]
fn kafka_roundtrip() {
    let brokers = std::env::var("KAFKA_BROKERS").unwrap_or_else(|_| "localhost:9092".to_owned());
    let topic = format!("mq-mock-hub-test-{}", std::process::id());
    let data_file = concat!(env!("CARGO_MANIFEST_DIR"), "/sample-data/orders.txt");

    let conn = Connection {
        id: "conn-1".to_owned(),
        name: "test".to_owned(),
        kind: BrokerKind::Kafka,
        kafka: KafkaConfig {
            brokers: brokers.clone(),
            security_protocol: SecurityProtocol::Plaintext,
            sasl: None,
        },
        rabbitmq: Default::default(),
    };
    let job = MockJob {
        id: "job-1".to_owned(),
        name: "roundtrip".to_owned(),
        connection_id: conn.id.clone(),
        data_file: data_file.to_owned(),
        topic: topic.clone(),
        exchange: String::new(),
        auto_declare: true,
        interval: Interval::HalfSecond,
        auto_start: false,
    };

    let handle = runner::spawn(job, conn).expect("spawn job");
    std::thread::sleep(Duration::from_millis(3300));
    handle.stop();
    let deadline = Instant::now() + Duration::from_secs(20);
    while handle.is_running() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(!handle.is_running(), "job thread did not stop");
    let status = handle.snapshot();
    eprintln!("status: sent={} failed={} round={} next_line={}", status.sent, status.failed, status.round, status.next_line);
    assert!(!status.fatal, "fatal: {:?}", status.last_error);
    assert_eq!(status.failed, 0, "some messages failed");
    assert!(status.sent >= 5, "expected at least 5 sends in 3.3s, got {}", status.sent);

    // 用消费者从分区 0 开头读取，校验顺序与内容
    let consumer: rdkafka::consumer::BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", format!("mq-mock-hub-test-{}", std::process::id()))
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("create consumer");
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(&topic, 0, Offset::Beginning)
        .expect("add partition");
    consumer.assign(&assignment).expect("assign");

    let lines = runner::load_lines(Path::new(data_file)).expect("load lines");
    let expected = status.sent as usize;
    let mut got: Vec<String> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while got.len() < expected && Instant::now() < deadline {
        if let Some(msg) = consumer.poll(rdkafka::util::Timeout::After(Duration::from_millis(500))) {
            let msg = msg.expect("poll error");
            let payload = msg
                .payload()
                .map(|p| String::from_utf8_lossy(p).to_string())
                .unwrap_or_default();
            got.push(payload);
        }
    }
    assert_eq!(got.len(), expected, "consumed {} of {} messages", got.len(), expected);
    for (i, g) in got.iter().enumerate() {
        assert_eq!(g, &lines[i % lines.len()], "mismatch at index {i}");
    }
    eprintln!("roundtrip OK: {expected} messages verified in order");
}
