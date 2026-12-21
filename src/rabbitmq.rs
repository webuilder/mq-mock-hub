//! RabbitMQ 客户端封装（AMQP 0-9-1，基于 lapin）。
//!
//! 提供：建立连接、检查 / 声明目标队列、带 publisher confirm 的同步发送，
//! 以及通过管理接口（HTTP）列出队列。这里全是阻塞式接口，供 mock 任务的发送线程使用：
//! lapin 是异步客户端，每个 [`Publisher`] 内部带一个单线程 tokio 运行时来驱动它。
//!
//! 发送语义：`mandatory` + 持久化消息（delivery_mode = 2）+ publisher confirm，
//! 每条报文等到 broker 的 ack 才算成功；没有路由到任何队列时 broker 会 basic.return，记为失败。

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use base64::Engine;
use lapin::options::{BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions};
use lapin::protocol::{AMQPErrorKind, AMQPSoftError};
use lapin::types::FieldTable;
use lapin::uri::{AMQPAuthority, AMQPScheme, AMQPUserInfo, AMQPUri};
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, Confirmation, Error, ErrorKind};
use tokio::runtime::Runtime;
use ureq::tls::{RootCerts, TlsConfig, TlsProvider};

use crate::broker::BrokerInfo;
use crate::config::{BrokerKind, RabbitMqConfig, encode_vhost};

/// 连接名（RabbitMQ 管理界面的 Connections 页里可以看到）
const CONNECTION_NAME: &str = "mq-mock-hub";
/// 单条报文等待 publisher confirm 的最长时间
pub const SEND_WAIT: Duration = Duration::from_secs(8);
/// 关闭连接时等待 broker 回应 Close-Ok 的最长时间
const CLOSE_WAIT: Duration = Duration::from_secs(2);

/// 面向用户的错误描述：broker 返回的 AMQP 错误带上错误码，网络错误直接给出 io 错误。
pub fn describe_error(e: &Error) -> String {
    match e.kind() {
        ErrorKind::ProtocolError(amqp) => {
            let code = amqp.get_id();
            let message = amqp.get_message();
            format!("RabbitMQ 返回错误 {code}：{message}")
        }
        ErrorKind::IOError(io) => io.to_string(),
        _ => e.to_string(),
    }
}

/// 是否为 broker 返回的某个 channel 级（soft）错误，例如 NOT_FOUND。
fn is_soft_error(e: &Error, code: AMQPSoftError) -> bool {
    matches!(
        e.kind(),
        ErrorKind::ProtocolError(amqp) if matches!(amqp.kind(), AMQPErrorKind::Soft(c) if *c == code)
    )
}

/// 按 lapin 的数据结构直接拼出连接参数（不经字符串解析，密码里的特殊字符不会被误读）。
pub fn amqp_uri(cfg: &RabbitMqConfig) -> AMQPUri {
    AMQPUri {
        scheme: if cfg.tls {
            AMQPScheme::AMQPS
        } else {
            AMQPScheme::AMQP
        },
        authority: AMQPAuthority {
            userinfo: AMQPUserInfo {
                username: cfg.username.trim().to_owned(),
                password: cfg.password.clone(),
            },
            host: cfg.host.trim().to_owned(),
            port: cfg.effective_port(),
        },
        vhost: cfg.vhost().to_owned(),
        query: Default::default(),
    }
}

/// 校验主机名格式：只允许主机名 / IP，端口单独填写。返回面向用户的错误描述。
pub fn validate_host(cfg: &RabbitMqConfig) -> Result<(), String> {
    let host = cfg.host.trim();
    if host.is_empty() {
        return Err("请填写 RabbitMQ 主机，例如 localhost（端口单独填写）".to_owned());
    }
    if host.contains([':', '/']) || host.chars().any(char::is_whitespace) {
        return Err(format!(
            "RabbitMQ 主机「{host}」格式不正确：只填主机名或 IP，端口请填在「端口」一栏"
        ));
    }
    Ok(())
}

async fn open_connection(cfg: &RabbitMqConfig) -> Result<Connection, Error> {
    Connection::connect_uri(
        amqp_uri(cfg),
        ConnectionProperties::default().with_connection_name(CONNECTION_NAME.into()),
    )
    .await
}

/// 打开一个处于 confirm 模式的 channel。
async fn open_channel(conn: &Connection) -> Result<Channel, Error> {
    let channel = conn.create_channel().await?;
    channel.confirm_select(ConfirmSelectOptions::default()).await?;
    Ok(channel)
}

/// lapin 的 IO 线程用 `Handle::block_on` 驱动网络读写，必须是多线程运行时；
/// 单线程（current_thread）运行时在 IO 线程上 block_on 会卡死。
fn new_runtime() -> Result<Runtime, String> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .thread_name("mq-rabbitmq")
        .build()
        .map_err(|e| format!("创建异步运行时失败：{e}"))
}

/// 关闭连接，并把「等 lapin 的 IO 线程退出」交给后台线程。
///
/// IO 线程退出前还会用到 tokio 运行时，所以运行时必须活到它退出为止；
/// 发送线程只负责发起关闭，不会在这里阻塞。
fn release(rt: Runtime, conn: Connection) {
    let graceful = conn.status().connected();
    // spawn 失败（系统资源耗尽）时 closure 连同句柄一起被 drop：lapin 会自动关闭连接，runtime 也随之释放
    let spawned = thread::Builder::new()
        .name("mq-rabbitmq-close".to_owned())
        .spawn(move || {
            if graceful {
                rt.block_on(async {
                    let _ = tokio::time::timeout(CLOSE_WAIT, conn.close(200, "bye".into())).await;
                });
            }
            // run() 会丢弃最后一个句柄并等待 IO 线程结束（连接已关闭 / 出错时它自行退出）
            let _ = conn.run();
            drop(rt);
        });
    if spawned.is_err() {
        eprintln!("mq-mock-hub: 无法启动 RabbitMQ 连接收尾线程");
    }
}

/// 目标队列检查的结果（仅默认交换机模式下有意义）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueCheck {
    /// 使用的是自定义交换机，不检查队列
    Skipped,
    /// 队列已存在
    Exists,
    /// 队列不存在，已自动声明为持久化队列
    Declared,
    /// 队列已存在，但参数（持久化等）与默认声明不一致；仍然可以向它发送
    ParamsMismatch,
}

/// 发送连接：一个 tokio 运行时 + 一条 AMQP 连接 + 一个 confirm 模式的 channel。
///
/// 用完调用 [`Publisher::shutdown`]（drop 时也会自动调用）。
pub struct Publisher {
    rt: Option<Runtime>,
    conn: Option<Connection>,
    channel: Option<Channel>,
    cfg: RabbitMqConfig,
    /// 交换机；空表示默认交换机（按 routing key 直接投递到同名队列）
    exchange: String,
    routing_key: String,
    auto_declare: bool,
    connect_timeout: Duration,
}

impl Publisher {
    /// 建立连接并打开 confirm 模式的 channel。`timeout` 分别限制 TCP + AMQP 握手、打开 channel 的时间。
    pub fn connect(
        cfg: &RabbitMqConfig,
        exchange: &str,
        routing_key: &str,
        auto_declare: bool,
        timeout: Duration,
    ) -> Result<Self, String> {
        validate_host(cfg)?;
        let rt = new_runtime()?;
        let conn = match rt.block_on(async {
            tokio::time::timeout(timeout, open_connection(cfg)).await
        }) {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) => {
                return Err(format!(
                    "无法连接 {}：{}",
                    cfg.endpoint(),
                    describe_error(&e)
                ))
            }
            Err(_) => {
                return Err(format!(
                    "连接 {} 超时（超过 {} 毫秒），请检查主机、端口与网络",
                    cfg.endpoint(),
                    timeout.as_millis()
                ))
            }
        };
        let channel = match rt.block_on(async {
            tokio::time::timeout(timeout, open_channel(&conn)).await
        }) {
            Ok(Ok(channel)) => channel,
            Ok(Err(e)) => {
                let err = format!(
                    "无法在 {} 上打开 channel：{}",
                    cfg.endpoint(),
                    describe_error(&e)
                );
                release(rt, conn);
                return Err(err);
            }
            Err(_) => {
                release(rt, conn);
                return Err(format!(
                    "在 {} 上打开 channel 超时（超过 {} 毫秒）",
                    cfg.endpoint(),
                    timeout.as_millis()
                ));
            }
        };
        Ok(Self {
            rt: Some(rt),
            conn: Some(conn),
            channel: Some(channel),
            cfg: cfg.clone(),
            exchange: exchange.trim().to_owned(),
            routing_key: routing_key.trim().to_owned(),
            auto_declare,
            connect_timeout: timeout,
        })
    }

    /// 连接与 channel 都处于可用状态。
    pub fn is_connected(&self) -> bool {
        self.conn
            .as_ref()
            .map(|c| c.status().connected())
            .unwrap_or(false)
            && self
                .channel
                .as_ref()
                .map(|c| c.status().connected())
                .unwrap_or(false)
    }

    /// 不含账号密码的 AMQP 地址，例如 amqp://localhost:5672/%2F
    pub fn endpoint(&self) -> String {
        self.cfg.endpoint()
    }

    /// 丢弃当前连接，按原参数重新建立（broker 重启、网络闪断后使用）。
    pub fn reconnect(&mut self) -> Result<(), String> {
        self.shutdown();
        let fresh = Self::connect(
            &self.cfg,
            &self.exchange,
            &self.routing_key,
            self.auto_declare,
            self.connect_timeout,
        )?;
        *self = fresh;
        Ok(())
    }

    /// 关闭连接。可重复调用。
    pub fn shutdown(&mut self) {
        self.channel = None;
        let (rt, conn) = match (self.rt.take(), self.conn.take()) {
            (Some(rt), Some(conn)) => (rt, conn),
            _ => return,
        };
        release(rt, conn);
    }

    /// 被动声明失败后 channel 已被 broker 关闭，重新开一个 confirm 模式的 channel。
    fn reopen_channel(&mut self) -> Result<(), String> {
        let (rt, conn) = match (self.rt.as_ref(), self.conn.as_ref()) {
            (Some(rt), Some(conn)) => (rt, conn),
            _ => return Err("连接已关闭".to_owned()),
        };
        let channel = rt
            .block_on(async { open_channel(conn).await })
            .map_err(|e| format!("重新打开 channel 失败：{}", describe_error(&e)))?;
        self.channel = Some(channel);
        Ok(())
    }

    /// 默认交换机模式下检查目标队列：已存在则直接用；不存在时按 `auto_declare` 决定是否自动声明
    ///（持久化队列）。使用自定义交换机时不做检查（由 exchange 的绑定决定路由）。
    pub fn ensure_queue(&mut self) -> Result<QueueCheck, String> {
        let rk = self.routing_key.clone();
        if !self.exchange.is_empty() {
            return Ok(QueueCheck::Skipped);
        }
        let (rt, channel) = match (self.rt.as_ref(), self.channel.as_ref()) {
            (Some(rt), Some(channel)) => (rt, channel),
            _ => return Err("连接已关闭".to_owned()),
        };
        // 被动声明只做存在性检查，不创建
        let passive = rt.block_on(async {
            channel
                .queue_declare(
                    rk.clone().into(),
                    QueueDeclareOptions {
                        passive: true,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await
        });
        match passive {
            Ok(_) => return Ok(QueueCheck::Exists),
            Err(e) if is_soft_error(&e, AMQPSoftError::NOTFOUND) => {}
            Err(e) if is_soft_error(&e, AMQPSoftError::PRECONDITIONFAILED) => {
                // RabbitMQ 对被动声明不校验参数，正常不会走到这里；保留此分支兼容会校验的
                // broker / 代理实现：队列确实存在，仍然可以向它发送
                self.reopen_channel()?;
                return Ok(QueueCheck::ParamsMismatch);
            }
            Err(e) => {
                self.reopen_channel().ok();
                return Err(format!("检查队列「{rk}」失败：{}", describe_error(&e)));
            }
        }
        if !self.auto_declare {
            return Err(format!(
                "目标队列「{rk}」不存在，且任务已关闭「自动声明队列」。请在 RabbitMQ 中创建该队列，或勾选「自动声明队列」"
            ));
        }
        // 被动声明返回 NOT_FOUND 后 channel 已被 broker 关闭，换一个新 channel 再声明
        self.reopen_channel()?;
        let (rt, channel) = match (self.rt.as_ref(), self.channel.as_ref()) {
            (Some(rt), Some(channel)) => (rt, channel),
            _ => return Err("连接已关闭".to_owned()),
        };
        rt.block_on(async {
            channel
                .queue_declare(
                    rk.clone().into(),
                    QueueDeclareOptions {
                        durable: true,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await
        })
        .map_err(|e| format!("自动声明队列「{rk}」失败：{}", describe_error(&e)))?;
        Ok(QueueCheck::Declared)
    }

    /// 同步发送一条报文：等到 publisher confirm（最多 SEND_WAIT）。成功返回写入日志的回执描述。
    pub fn send(&mut self, payload: &[u8]) -> Result<String, String> {
        let (rt, channel) = match (self.rt.as_ref(), self.channel.as_ref()) {
            (Some(rt), Some(channel)) => (rt, channel),
            _ => return Err("连接已关闭".to_owned()),
        };
        let exchange = self.exchange.clone();
        let rk = self.routing_key.clone();
        let timeout_msg = format!(
            "等待 RabbitMQ 确认超时（超过 {} 毫秒）",
            SEND_WAIT.as_millis()
        );
        let outcome: Result<Confirmation, String> = rt.block_on(async {
            let confirm = match channel
                .basic_publish(
                    exchange.clone().into(),
                    rk.clone().into(),
                    BasicPublishOptions {
                        mandatory: true,
                        ..Default::default()
                    },
                    payload,
                    // 持久化消息（2 = persistent）；不设置 content_type，报文体原样发送
                    BasicProperties::default().with_delivery_mode(2),
                )
                .await
            {
                Ok(confirm) => confirm,
                Err(e) => return Err(describe_error(&e)),
            };
            match tokio::time::timeout(SEND_WAIT, confirm).await {
                Ok(Ok(confirmation)) => Ok(confirmation),
                Ok(Err(e)) => Err(describe_error(&e)),
                Err(_) => Err(timeout_msg.clone()),
            }
        });
        let confirmation = outcome?;
        match confirmation {
            Confirmation::Ack(None) | Confirmation::NotRequested => Ok(self.receipt()),
            Confirmation::Ack(Some(ret)) => Err(format!(
                "无法路由：{} 没有匹配的队列（{} {}），请检查 routing key 或 exchange 的绑定",
                self.describe_route(),
                ret.reply_text,
                ret.reply_code
            )),
            Confirmation::Nack(_) => Err("RabbitMQ 未能接收该报文（nack）".to_owned()),
        }
    }

    fn describe_route(&self) -> String {
        if self.exchange.is_empty() {
            format!("routing key「{}」", self.routing_key)
        } else {
            format!(
                "exchange「{}」→ routing key「{}」",
                self.exchange, self.routing_key
            )
        }
    }

    /// 写入运行日志的回执，例如 "默认交换机 → orders" 或 "orders.direct → created"
    pub fn receipt(&self) -> String {
        if self.exchange.is_empty() {
            format!("默认交换机 → {}", self.routing_key)
        } else {
            format!("{} → {}", self.exchange, self.routing_key)
        }
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// 按字符（而非字节）截断到至多 `max` 个字符，避免把多字节字符切成半个。
fn truncate_chars(s: &mut String, max: usize) {
    if s.chars().count() <= max {
        return;
    }
    let cut = s
        .char_indices()
        .nth(max)
        .map(|(i, _)| i)
        .unwrap_or(s.len());
    s.truncate(cut);
}

/// 通过管理接口 `GET /api/queues/{vhost}` 列出当前虚拟主机下的队列名（已排序）。
#[allow(deprecated)] // ring provider 暂不支持后量子算法，但仍是 ureq/rustls 的标准组合
pub fn list_queues(cfg: &RabbitMqConfig, timeout: Duration) -> Result<Vec<String>, String> {
    let tls = TlsConfig::builder()
        .provider(TlsProvider::Rustls)
        .root_certs(RootCerts::PlatformVerifier)
        .unversioned_rustls_crypto_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .build();
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .tls_config(tls)
        .timeout_global(Some(timeout))
        .build()
        .new_agent();
    let base = cfg.management_base_url();
    let url = format!("{base}/api/queues/{}", encode_vhost(cfg.vhost()));
    let auth = base64::engine::general_purpose::STANDARD.encode(format!(
        "{}:{}",
        cfg.username.trim(),
        cfg.password
    ));
    let mut resp = agent
        .get(&url)
        .header("Authorization", format!("Basic {auth}"))
        .call()
        .map_err(|e| format!("请求 {url} 失败：{e}"))?;
    let status = resp.status();
    if status != 200 {
        let mut body = resp.body_mut().read_to_string().unwrap_or_default();
        truncate_chars(&mut body, 200);
        return Err(format!("HTTP {} {body}", status.as_u16()));
    }
    let value: serde_json::Value = resp
        .body_mut()
        .read_json()
        .map_err(|e| format!("解析 {url} 的响应失败：{e}"))?;
    let mut names: Vec<String> = value
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|q| q.get("name")?.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    Ok(names)
}

/// 探测连接：先用 AMQP 验证地址 / 账号 / 虚拟主机，再通过管理接口列出队列。
/// 管理接口不可用不算失败（很多环境不开放 15672 端口），只在结果里带一句提示。
pub fn probe(cfg: &RabbitMqConfig, timeout: Duration) -> Result<BrokerInfo, String> {
    let mut publisher = Publisher::connect(cfg, "", "", false, timeout)?;
    let (targets, hint) = match list_queues(cfg, timeout) {
        Ok(queues) => (queues, None),
        Err(e) => (
            Vec::new(),
            Some(format!("管理接口不可用，无法列出队列：{e}")),
        ),
    };
    publisher.shutdown();
    let node = format!("{}:{}", cfg.host.trim(), cfg.effective_port());
    Ok(BrokerInfo {
        kind: BrokerKind::RabbitMq,
        endpoint: cfg.endpoint(),
        brokers: vec![node.clone()],
        targets,
        hint,
        health_label: node,
    })
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        DEFAULT_RABBITMQ_MANAGEMENT_PORT, DEFAULT_RABBITMQ_PORT, DEFAULT_RABBITMQ_TLS_PORT,
    };

    fn cfg(host: &str) -> RabbitMqConfig {
        RabbitMqConfig {
            host: host.to_owned(),
            ..Default::default()
        }
    }

    #[test]
    fn host_validation() {
        assert!(validate_host(&cfg("localhost")).is_ok());
        assert!(validate_host(&cfg(" 10.0.0.1 ")).is_ok());
        let err = validate_host(&cfg("   ")).unwrap_err();
        assert!(err.contains("主机"), "{err}");
        let err = validate_host(&cfg("localhost:5672")).unwrap_err();
        assert!(err.contains("端口"), "{err}");
        let err = validate_host(&cfg("amqp://localhost")).unwrap_err();
        assert!(err.contains("格式不正确"), "{err}");
    }

    #[test]
    fn connect_rejects_bad_host_without_network() {
        let err = Publisher::connect(&cfg("localhost:5672"), "", "q", true, Duration::from_secs(1))
            .err()
            .expect("带端口的主机名应被拒绝");
        assert!(err.contains("端口"), "{err}");
    }

    #[test]
    fn uri_carries_scheme_vhost_and_credentials() {
        let mut c = cfg("rabbit.example.com");
        c.port = 0;
        c.virtual_host = "prod".to_owned();
        c.username = " app ".to_owned();
        c.password = "p@ss:word/1".to_owned();
        let uri = amqp_uri(&c);
        assert!(matches!(uri.scheme, AMQPScheme::AMQP));
        assert_eq!(uri.authority.host, "rabbit.example.com");
        assert_eq!(uri.authority.port, DEFAULT_PORT);
        assert_eq!(uri.authority.userinfo.username, "app");
        assert_eq!(uri.authority.userinfo.password, "p@ss:word/1");
        assert_eq!(uri.vhost, "prod");

        c.tls = true;
        let uri = amqp_uri(&c);
        assert!(matches!(uri.scheme, AMQPScheme::AMQPS));
        assert_eq!(uri.authority.port, DEFAULT_TLS_PORT);
        assert_eq!(c.endpoint(), "amqps://rabbit.example.com:5671/prod");
    }

    #[test]
    fn protocol_errors_carry_code_and_message() {
        let soft = lapin::protocol::AMQPError::new(
            AMQPErrorKind::Soft(AMQPSoftError::NOTFOUND),
            "NOT_FOUND - no queue 'x' in vhost '/'".into(),
        );
        let e: Error = ErrorKind::ProtocolError(soft).into();
        let text = describe_error(&e);
        assert!(text.contains("404"), "{text}");
        assert!(text.contains("no queue"), "{text}");
        assert!(is_soft_error(&e, AMQPSoftError::NOTFOUND));
        assert!(!is_soft_error(&e, AMQPSoftError::PRECONDITIONFAILED));

        let io: Error = ErrorKind::IOError(Arc::new(std::io::Error::other("boom"))).into();
        assert_eq!(describe_error(&io), "boom");
        assert!(!is_soft_error(&io, AMQPSoftError::NOTFOUND));
    }

    #[test]
    fn receipt_describes_route() {
        let mut p = Publisher {
            rt: None,
            conn: None,
            channel: None,
            cfg: cfg("localhost"),
            exchange: String::new(),
            routing_key: "orders".to_owned(),
            auto_declare: true,
            connect_timeout: Duration::from_secs(1),
        };
        assert_eq!(p.receipt(), "默认交换机 → orders");
        assert_eq!(p.describe_route(), "routing key「orders」");
        assert!(!p.is_connected());
        // 未连接时发送 / 检查队列都不应 panic
        assert!(p.send(b"x").is_err());
        assert!(p.ensure_queue().is_err());

        p.exchange = "orders.direct".to_owned();
        assert_eq!(p.receipt(), "orders.direct → orders");
        assert_eq!(p.describe_route(), "exchange「orders.direct」→ routing key「orders」");
        assert_eq!(p.ensure_queue(), Ok(QueueCheck::Skipped));
        // shutdown 可重复调用
        p.shutdown();
        p.shutdown();
    }

    #[test]
    fn char_truncation_keeps_whole_characters() {
        let mut s = "报文报文报文".to_owned();
        truncate_chars(&mut s, 200);
        assert_eq!(s, "报文报文报文");
        truncate_chars(&mut s, 4);
        assert_eq!(s, "报文报文");
        truncate_chars(&mut s, 3);
        assert_eq!(s, "报文报");
        truncate_chars(&mut s, 0);
        assert_eq!(s, "");
    }

    #[test]
    fn management_request_failure_is_reported() {
        // 本机 1 端口没有 HTTP 服务：请求应失败并带上 URL
        let mut c = cfg("127.0.0.1");
        c.management_url = "http://127.0.0.1:1".to_owned();
        let err = list_queues(&c, Duration::from_secs(3)).unwrap_err();
        assert!(err.contains("http://127.0.0.1:1/api/queues/%2F"), "{err}");
    }

    const DEFAULT_PORT: u16 = DEFAULT_RABBITMQ_PORT;
    const DEFAULT_TLS_PORT: u16 = DEFAULT_RABBITMQ_TLS_PORT;

    #[test]
    fn management_url_derivation() {
        let mut c = cfg("localhost");
        assert_eq!(c.management_base_url(), format!("http://localhost:{DEFAULT_RABBITMQ_MANAGEMENT_PORT}"));
        c.tls = true;
        assert_eq!(c.management_base_url(), format!("https://localhost:{DEFAULT_RABBITMQ_MANAGEMENT_PORT}"));
        c.management_url = "https://mgmt.example.com/ ".to_owned();
        assert_eq!(c.management_base_url(), "https://mgmt.example.com");
    }
}
