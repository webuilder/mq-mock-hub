//! Kafka 客户端封装：构造 librdkafka 配置、创建生产者、探测集群元数据。

use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::time::{Duration, Instant};

use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::Message;
use rdkafka::producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::util::Timeout;

use crate::config::KafkaConfig;

/// 当前构建是否带有 SSL 支持（cargo build --features kafka-ssl）。
pub const SSL_SUPPORTED: bool = cfg!(feature = "kafka-ssl");

/// 单条报文等待 broker 确认的最长时间（librdkafka 侧）。
pub const MESSAGE_TIMEOUT_MS: &str = "5000";
/// 同步等待单条报文结果的时间，需大于 message.timeout.ms。
pub const SEND_WAIT: Duration = Duration::from_millis(8000);
/// 等待投递结果时调用 poll 的周期。
const POLL: Duration = Duration::from_millis(50);

/// 单条报文的投递结果：成功时为 (partition, offset)，失败时为错误描述。
pub type DeliveryOutcome = Result<(i32, i64), String>;

#[derive(Debug, Clone, Default)]
pub struct BrokerInfo {
    pub brokers: Vec<String>,
    pub topics: Vec<String>,
}

impl BrokerInfo {
    pub fn summary(&self) -> String {
        let mut s = format!(
            "连接成功：{} 个 broker（{}），{} 个 topic",
            self.brokers.len(),
            self.brokers.join(", "),
            self.topics.len()
        );
        if !self.topics.is_empty() {
            let shown = self
                .topics
                .iter()
                .take(8)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            s.push('：');
            s.push_str(&shown);
            if self.topics.len() > 8 {
                s.push_str(" …");
            }
        }
        s
    }
}

/// 根据连接配置生成 librdkafka 的 ClientConfig（地址、认证、安全协议）。
pub fn build_client_config(kafka: &KafkaConfig) -> Result<ClientConfig, String> {
    let brokers = kafka.broker_list();
    if brokers.is_empty() {
        return Err("Kafka 地址不能为空".to_owned());
    }
    if kafka.security_protocol.uses_ssl() && !SSL_SUPPORTED {
        return Err(
            "当前构建未启用 SSL 支持，请使用 cargo build --release --features kafka-ssl 重新编译"
                .to_owned(),
        );
    }
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", brokers.join(","));
    cfg.set("client.id", "mq-mock-hub");
    cfg.set(
        "security.protocol",
        kafka.security_protocol.librdkafka_name(),
    );
    if kafka.security_protocol.uses_sasl() {
        let sasl = kafka
            .sasl
            .as_ref()
            .ok_or_else(|| "选择了 SASL 认证，请填写 SASL 用户名和密码".to_owned())?;
        if sasl.username.trim().is_empty() {
            return Err("SASL 用户名不能为空".to_owned());
        }
        cfg.set("sasl.mechanism", sasl.mechanism.librdkafka_name());
        cfg.set("sasl.username", sasl.username.trim());
        cfg.set("sasl.password", sasl.password.as_str());
    }
    Ok(cfg)
}

/// 自定义生产者上下文：librdkafka 的投递回调把每条报文的结果通过 channel 送回发送线程。
struct CallbackContext {
    tx: mpsc::SyncSender<DeliveryOutcome>,
}

impl ClientContext for CallbackContext {}

impl ProducerContext for CallbackContext {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _opaque: Self::DeliveryOpaque) {
        let outcome = match result {
            Ok(msg) => Ok((msg.partition(), msg.offset())),
            Err((e, _)) => Err(e.to_string()),
        };
        // 同一时刻最多一条报文在途，容量 1 足够；发送失败说明结果已被丢弃（例如上次等待超时后）
        let _ = self.tx.try_send(outcome);
    }
}

/// 同步发送使用的生产者：每条报文入队后阻塞等待 broker 确认或超时。
pub struct SyncProducer {
    inner: BaseProducer<CallbackContext>,
    rx: Receiver<DeliveryOutcome>,
}

impl SyncProducer {
    /// 创建生产者（acks=all，单条报文最多等待 MESSAGE_TIMEOUT_MS）。
    pub fn create(kafka: &KafkaConfig) -> Result<SyncProducer, String> {
        let mut cfg = build_client_config(kafka)?;
        cfg.set("acks", "all");
        cfg.set("message.timeout.ms", MESSAGE_TIMEOUT_MS);
        // 不做本地批量缓冲，调用方逐条同步等待结果
        cfg.set("queue.buffering.max.ms", "0");
        cfg.set("socket.keepalive.enable", "true");
        cfg.set("reconnect.backoff.max.ms", "5000");
        cfg.set("enable.idempotence", "false");
        cfg.set("compression.codec", "none");
        let (tx, rx) = mpsc::sync_channel::<DeliveryOutcome>(1);
        let inner = cfg
            .create_with_context(CallbackContext { tx })
            .map_err(|e| format!("创建 Kafka 生产者失败：{e}"))?;
        Ok(SyncProducer { inner, rx })
    }

    /// 获取 topic 元数据：用于校验连通性，并在集群允许时触发 topic 自动创建。
    pub fn fetch_metadata(&self, topic: &str, timeout: Duration) -> Result<(), KafkaError> {
        self.inner
            .client()
            .fetch_metadata(Some(topic), Timeout::After(timeout))
            .map(|_| ())
    }

    /// 同步发送一条报文：入队后轮询投递回调，直到收到结果或超过 SEND_WAIT。
    pub fn send_sync(&mut self, topic: &str, payload: &[u8]) -> DeliveryOutcome {
        // 丢弃上一次等待超时后才到达的结果
        while self.rx.try_recv().is_ok() {}
        let record = BaseRecord::<(), [u8]>::to(topic).payload(payload);
        if let Err((e, _)) = self.inner.send(record) {
            return Err(e.to_string());
        }
        let deadline = Instant::now() + SEND_WAIT;
        loop {
            self.inner.poll(POLL);
            match self.rx.try_recv() {
                Ok(outcome) => return outcome,
                Err(TryRecvError::Disconnected) => {
                    return Err("投递结果通道已关闭".to_owned());
                }
                Err(TryRecvError::Empty) => {}
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "等待 broker 确认超时（超过 {} 毫秒）",
                    SEND_WAIT.as_millis()
                ));
            }
        }
    }

    /// 等待队列中剩余的报文处理完毕（停止任务时调用）。
    pub fn flush(&self, timeout: Duration) {
        let _ = self.inner.flush(Timeout::After(timeout));
    }
}

/// 探测集群：获取 broker 列表与 topic 列表，用于“测试连接”和刷新 topic 下拉框。
pub fn probe(kafka: &KafkaConfig, timeout: Duration) -> Result<BrokerInfo, String> {
    let cfg = build_client_config(kafka)?;
    let consumer: BaseConsumer = cfg
        .create()
        .map_err(|e| format!("创建 Kafka 客户端失败：{e}"))?;
    let metadata = consumer
        .fetch_metadata(None, Timeout::After(timeout))
        .map_err(|e| format!("连接 Kafka 失败：{e}"))?;
    let brokers = metadata
        .brokers()
        .iter()
        .map(|b| format!("{}:{}", b.host(), b.port()))
        .collect();
    let mut topics: Vec<String> = metadata
        .topics()
        .iter()
        .filter(|t| !t.name().starts_with("__"))
        .map(|t| t.name().to_owned())
        .collect();
    topics.sort();
    Ok(BrokerInfo { brokers, topics })
}

/// 判断元数据错误是否只是“topic 尚不存在”（集群允许自动创建时可以继续发送）。
pub fn is_unknown_topic(err: &KafkaError) -> bool {
    matches!(err, KafkaError::MetadataFetch(code) if *code == RDKafkaErrorCode::UnknownTopicOrPartition)
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{SaslConfig, SaslMechanism, SecurityProtocol};

    fn kafka_cfg(brokers: &str, protocol: SecurityProtocol, sasl: Option<SaslConfig>) -> KafkaConfig {
        KafkaConfig {
            brokers: brokers.to_owned(),
            security_protocol: protocol,
            sasl,
        }
    }

    #[test]
    fn client_config_requires_brokers() {
        let err = build_client_config(&kafka_cfg(" , ", SecurityProtocol::Plaintext, None)).unwrap_err();
        assert!(err.contains("地址不能为空"), "{err}");
    }

    #[test]
    fn client_config_sets_bootstrap_and_protocol() {
        let cfg = build_client_config(&kafka_cfg(" a:9092 , b:9092 ", SecurityProtocol::Plaintext, None)).unwrap();
        assert_eq!(cfg.get("bootstrap.servers"), Some("a:9092,b:9092"));
        assert_eq!(cfg.get("security.protocol"), Some("plaintext"));
        assert_eq!(cfg.get("sasl.username"), None);
    }

    #[test]
    fn sasl_requires_credentials() {
        let err = build_client_config(&kafka_cfg("a:9092", SecurityProtocol::SaslPlaintext, None)).unwrap_err();
        assert!(err.contains("SASL"), "{err}");

        let empty_user = SaslConfig {
            mechanism: SaslMechanism::Plain,
            username: " ".to_owned(),
            password: "pw".to_owned(),
        };
        let err = build_client_config(&kafka_cfg("a:9092", SecurityProtocol::SaslSsl, Some(empty_user))).unwrap_err();
        if SSL_SUPPORTED {
            assert!(err.contains("用户名不能为空"), "{err}");
        } else {
            assert!(err.contains("SSL"), "{err}");
        }

        let sasl = SaslConfig {
            mechanism: SaslMechanism::ScramSha256,
            username: " user ".to_owned(),
            password: "pw".to_owned(),
        };
        if let Ok(cfg) = build_client_config(&kafka_cfg("a:9092", SecurityProtocol::SaslPlaintext, Some(sasl))) {
            assert_eq!(cfg.get("sasl.username"), Some("user"));
            assert_eq!(cfg.get("sasl.password"), Some("pw"));
            assert_eq!(cfg.get("sasl.mechanism"), Some("SCRAM-SHA-256"));
            assert_eq!(cfg.get("security.protocol"), Some("sasl_plaintext"));
        }
    }

    #[test]
    fn unknown_topic_detection() {
        let unknown = KafkaError::MetadataFetch(RDKafkaErrorCode::UnknownTopicOrPartition);
        assert!(is_unknown_topic(&unknown));
        assert!(!is_unknown_topic(&KafkaError::MessageProduction(
            RDKafkaErrorCode::UnknownTopicOrPartition
        )));
        assert!(!is_unknown_topic(&KafkaError::MetadataFetch(
            RDKafkaErrorCode::BrokerTransportFailure
        )));
    }
}
