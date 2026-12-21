//! 配置数据模型与配置文件读写。
//!
//! 配置保存为 JSON 文件，默认位于用户配置目录下的 mq-mock-hub/config.json，
//! 也可以通过命令行第一个参数指定配置文件路径。

use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub const APP_DIR_NAME: &str = "mq-mock-hub";
pub const CONFIG_VERSION: u32 = 1;

// ---------------------------------------------------------------------------
// 连接
// ---------------------------------------------------------------------------

/// MQ 类型。目前支持 Kafka 与 RabbitMQ，后续可扩展 RocketMQ / Pulsar 等。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrokerKind {
    Kafka,
    #[serde(rename = "rabbitmq")]
    RabbitMq,
}

impl BrokerKind {
    pub fn label(self) -> &'static str {
        match self {
            BrokerKind::Kafka => "Kafka",
            BrokerKind::RabbitMq => "RabbitMQ",
        }
    }

    /// 报文发往的目标在界面上叫什么：Kafka 是 Topic，RabbitMQ 是 Routing Key。
    pub fn target_label(self) -> &'static str {
        match self {
            BrokerKind::Kafka => "Topic",
            BrokerKind::RabbitMq => "Routing Key",
        }
    }

    /// 「刷新」按钮拉取的列表叫什么：Kafka 是 topic 列表，RabbitMQ 是队列列表。
    pub fn target_collection_label(self) -> &'static str {
        match self {
            BrokerKind::Kafka => "Topic",
            BrokerKind::RabbitMq => "队列",
        }
    }

    /// 新建连接时的默认名称。第 1 个（index 0）默认指向本地 Docker 服务。
    pub fn default_connection_name(self, index: usize) -> String {
        match self {
            BrokerKind::Kafka => {
                if index == 0 {
                    "本地 Kafka".to_owned()
                } else {
                    format!("Kafka 连接 {}", index + 1)
                }
            }
            BrokerKind::RabbitMq => {
                if index == 0 {
                    "本地 RabbitMQ".to_owned()
                } else {
                    format!("RabbitMQ 连接 {}", index + 1)
                }
            }
        }
    }

    pub const ALL: &'static [BrokerKind] = &[BrokerKind::Kafka, BrokerKind::RabbitMq];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SecurityProtocol {
    #[default]
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

impl SecurityProtocol {
    pub const ALL: &'static [SecurityProtocol] = &[
        SecurityProtocol::Plaintext,
        SecurityProtocol::Ssl,
        SecurityProtocol::SaslPlaintext,
        SecurityProtocol::SaslSsl,
    ];

    pub fn librdkafka_name(self) -> &'static str {
        match self {
            SecurityProtocol::Plaintext => "plaintext",
            SecurityProtocol::Ssl => "ssl",
            SecurityProtocol::SaslPlaintext => "sasl_plaintext",
            SecurityProtocol::SaslSsl => "sasl_ssl",
        }
    }

    pub fn short_label(self) -> &'static str {
        match self {
            SecurityProtocol::Plaintext => "PLAINTEXT",
            SecurityProtocol::Ssl => "SSL",
            SecurityProtocol::SaslPlaintext => "SASL_PLAINTEXT",
            SecurityProtocol::SaslSsl => "SASL_SSL",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            SecurityProtocol::Plaintext => "PLAINTEXT（不加密、不认证）",
            SecurityProtocol::Ssl => "SSL（TLS 加密）",
            SecurityProtocol::SaslPlaintext => "SASL/PLAINTEXT（账号认证，不加密）",
            SecurityProtocol::SaslSsl => "SASL/SSL（账号认证 + TLS 加密）",
        }
    }

    pub fn uses_sasl(self) -> bool {
        matches!(
            self,
            SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
        )
    }

    pub fn uses_ssl(self) -> bool {
        matches!(self, SecurityProtocol::Ssl | SecurityProtocol::SaslSsl)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SaslMechanism {
    #[default]
    Plain,
    ScramSha256,
    ScramSha512,
}

impl SaslMechanism {
    pub const ALL: &'static [SaslMechanism] = &[
        SaslMechanism::Plain,
        SaslMechanism::ScramSha256,
        SaslMechanism::ScramSha512,
    ];

    pub fn librdkafka_name(self) -> &'static str {
        match self {
            SaslMechanism::Plain => "PLAIN",
            SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
            SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }

    pub fn label(self) -> &'static str {
        self.librdkafka_name()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaslConfig {
    pub mechanism: SaslMechanism,
    pub username: String,
    pub password: String,
}

impl Default for SaslConfig {
    fn default() -> Self {
        Self {
            mechanism: SaslMechanism::Plain,
            username: String::new(),
            password: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaConfig {
    /// broker 地址列表，逗号分隔，例如 host1:9092,host2:9092
    pub brokers: String,
    #[serde(default)]
    pub security_protocol: SecurityProtocol,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl: Option<SaslConfig>,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092".to_owned(),
            security_protocol: SecurityProtocol::Plaintext,
            sasl: None,
        }
    }
}

impl KafkaConfig {
    pub fn broker_list(&self) -> Vec<&str> {
        self.brokers
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect()
    }

    /// 用于界面展示的一行摘要。
    pub fn summary(&self) -> String {
        match self.security_protocol {
            SecurityProtocol::Plaintext => self.brokers.clone(),
            p => format!("{}  [{}]", self.brokers, p.short_label()),
        }
    }
}

/// RabbitMQ 默认 AMQP 端口 / AMQPS（TLS）端口 / 管理接口端口。
pub const DEFAULT_RABBITMQ_PORT: u16 = 5672;
pub const DEFAULT_RABBITMQ_TLS_PORT: u16 = 5671;
pub const DEFAULT_RABBITMQ_MANAGEMENT_PORT: u16 = 15672;

/// RabbitMQ 连接参数（AMQP 0-9-1）。
///
/// 老版本配置文件里的连接没有这个字段，全部按默认值处理（本地 guest 账号、默认 vhost）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RabbitMqConfig {
    pub host: String,
    /// 0 表示使用默认端口（5672；启用 TLS 时为 5671）
    pub port: u16,
    /// 虚拟主机，默认 "/"
    pub virtual_host: String,
    pub username: String,
    pub password: String,
    /// 是否使用 amqps（TLS）
    pub tls: bool,
    /// 管理接口根地址（如 http://host:15672），用于刷新队列列表；留空则按 host 推算
    pub management_url: String,
}

impl Default for RabbitMqConfig {
    fn default() -> Self {
        Self {
            host: "localhost".to_owned(),
            port: DEFAULT_RABBITMQ_PORT,
            virtual_host: "/".to_owned(),
            username: "guest".to_owned(),
            password: "guest".to_owned(),
            tls: false,
            management_url: String::new(),
        }
    }
}

impl RabbitMqConfig {
    /// 虚拟主机（已 trim；空白视为默认的 "/"）。
    pub fn vhost(&self) -> &str {
        let v = self.virtual_host.trim();
        if v.is_empty() {
            "/"
        } else {
            v
        }
    }

    pub fn effective_port(&self) -> u16 {
        if self.port == 0 {
            if self.tls {
                DEFAULT_RABBITMQ_TLS_PORT
            } else {
                DEFAULT_RABBITMQ_PORT
            }
        } else {
            self.port
        }
    }

    /// 不含账号密码的 AMQP 地址，用于日志与界面展示，例如 amqp://localhost:5672/%2F
    pub fn endpoint(&self) -> String {
        let scheme = if self.tls { "amqps" } else { "amqp" };
        format!(
            "{}://{}:{}/{}",
            scheme,
            self.host.trim(),
            self.effective_port(),
            encode_vhost(self.vhost())
        )
    }

    /// 用于界面展示的一行摘要。
    pub fn summary(&self) -> String {
        let mut s = format!("{}:{}", self.host.trim(), self.effective_port());
        let vhost = self.vhost();
        if vhost != "/" {
            s.push_str(&format!("  [vhost {vhost}]"));
        }
        if self.tls {
            s.push_str("  [AMQPS]");
        }
        s
    }

    /// 管理接口根地址（不带末尾斜杠）。自定义地址优先，否则按 host 与 TLS 推算。
    pub fn management_base_url(&self) -> String {
        let custom = self.management_url.trim().trim_end_matches('/');
        if !custom.is_empty() {
            return custom.to_owned();
        }
        let scheme = if self.tls { "https" } else { "http" };
        format!(
            "{}://{}:{}",
            scheme,
            self.host.trim(),
            DEFAULT_RABBITMQ_MANAGEMENT_PORT
        )
    }
}

/// 对虚拟主机名做 URL 路径编码：AMQP URI 把路径当作 vhost，"/" 必须写成 %2F
/// （lapin 把空路径当作默认 vhost，却把 "/" 当作空 vhost），其它非字母数字字节也按字节百分号编码。
pub fn encode_vhost(vhost: &str) -> String {
    if vhost == "/" {
        return "%2F".to_owned();
    }
    let mut out = String::with_capacity(vhost.len());
    for b in vhost.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// 一个 MQ 连接。不同类型 MQ 的连接参数放在各自的字段中，由 kind 决定实际使用哪一个。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Connection {
    pub id: String,
    pub name: String,
    pub kind: BrokerKind,
    #[serde(default)]
    pub kafka: KafkaConfig,
    #[serde(default)]
    pub rabbitmq: RabbitMqConfig,
}

impl Connection {
    /// 界面展示的一行摘要（按 MQ 类型）。
    pub fn summary(&self) -> String {
        match self.kind {
            BrokerKind::Kafka => self.kafka.summary(),
            BrokerKind::RabbitMq => self.rabbitmq.summary(),
        }
    }
}

// ---------------------------------------------------------------------------
// 发送间隔
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum Interval {
    #[serde(rename = "500ms")]
    HalfSecond,
    #[serde(rename = "1s")]
    #[default]
    OneSecond,
    #[serde(rename = "2s")]
    TwoSeconds,
    #[serde(rename = "5s")]
    FiveSeconds,
    #[serde(rename = "custom")]
    Custom { millis: u64 },
}

impl Interval {
    pub const PRESETS: &'static [Interval] = &[
        Interval::HalfSecond,
        Interval::OneSecond,
        Interval::TwoSeconds,
        Interval::FiveSeconds,
    ];

    pub const MIN_CUSTOM_MILLIS: u64 = 50;
    pub const MAX_CUSTOM_MILLIS: u64 = 86_400_000;

    pub fn from_millis(millis: u64) -> Interval {
        match millis {
            500 => Interval::HalfSecond,
            1000 => Interval::OneSecond,
            2000 => Interval::TwoSeconds,
            5000 => Interval::FiveSeconds,
            m => Interval::Custom { millis: m },
        }
    }

    pub fn millis(self) -> u64 {
        match self {
            Interval::HalfSecond => 500,
            Interval::OneSecond => 1000,
            Interval::TwoSeconds => 2000,
            Interval::FiveSeconds => 5000,
            Interval::Custom { millis } => millis.max(1),
        }
    }

    /// 下拉框 / 列表中显示的名称。
    pub fn label(self) -> String {
        match self {
            Interval::HalfSecond => "0.5 秒".to_owned(),
            Interval::OneSecond => "1 秒".to_owned(),
            Interval::TwoSeconds => "2 秒".to_owned(),
            Interval::FiveSeconds => "5 秒".to_owned(),
            Interval::Custom { millis } => format!("自定义 · {} ms", millis),
        }
    }

    /// 日志里使用的可读描述。
    pub fn describe(self) -> String {
        let ms = self.millis();
        if ms.is_multiple_of(1000) {
            format!("{} 秒", ms / 1000)
        } else {
            format!("{} 毫秒", ms)
        }
    }
}

// ---------------------------------------------------------------------------
// 任务与应用配置
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MockJob {
    pub id: String,
    pub name: String,
    pub connection_id: String,
    /// 数据文件路径，每行一条报文
    pub data_file: String,
    /// 发送目标：Kafka 为 topic 名；RabbitMQ 为 routing key
    pub topic: String,
    /// 仅 RabbitMQ：交换机名称，留空表示默认交换机（按 routing key 直接投递到同名队列）
    #[serde(default)]
    pub exchange: String,
    /// 仅 RabbitMQ：使用默认交换机且目标队列不存在时，自动声明一个同名持久化队列
    #[serde(default = "default_true")]
    pub auto_declare: bool,
    #[serde(default)]
    pub interval: Interval,
    /// 程序启动（或加载配置）时自动开始发送
    #[serde(default)]
    pub auto_start: bool,
}

// ---------------------------------------------------------------------------
// 界面偏好
// ---------------------------------------------------------------------------

/// 界面主题。
///
/// 变体顺序有要求：serde 的 `#[serde(other)]` 只能标在最后一个变体上，
/// 它让配置文件里无法识别的主题值回退为「跟随系统」，而不是整个配置加载失败。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThemeMode {
    Light,
    Dark,
    /// 跟随操作系统（桌面端系统切换深浅色时自动跟随）
    #[default]
    #[serde(other)]
    System,
}

impl ThemeMode {
    pub const ALL: [ThemeMode; 3] = [ThemeMode::System, ThemeMode::Light, ThemeMode::Dark];

    pub fn label(self) -> &'static str {
        match self {
            ThemeMode::System => "跟随系统",
            ThemeMode::Light => "浅色",
            ThemeMode::Dark => "深色",
        }
    }
}

/// 主区域上下分栏高度下限/上限（逻辑像素），超出范围的值在 normalize() 时裁剪。
pub const BOTTOM_PANE_MIN_HEIGHT: u32 = 120;
pub const BOTTOM_PANE_MAX_HEIGHT: u32 = 4000;

/// 界面偏好设置（随配置文件保存）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UiPrefs {
    pub theme: ThemeMode,
    /// 下半部分（运行状态 + 日志）的高度。None 表示尚未手动拖动过分隔条，按内容自适应。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bottom_pane_height: Option<u32>,
}

impl UiPrefs {
    /// 修正越界的分栏高度。
    pub fn normalize(&mut self) {
        if let Some(h) = self.bottom_pane_height {
            self.bottom_pane_height = Some(h.clamp(BOTTOM_PANE_MIN_HEIGHT, BOTTOM_PANE_MAX_HEIGHT));
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppConfig {
    #[serde(default = "default_version")]
    pub version: u32,
    #[serde(default)]
    pub connections: Vec<Connection>,
    #[serde(default)]
    pub jobs: Vec<MockJob>,
    #[serde(default)]
    pub selected_connection_id: Option<String>,
    #[serde(default)]
    pub selected_job_id: Option<String>,
    /// 界面偏好（主题、分栏高度）。旧版本配置文件没有这个字段，按默认值处理。
    #[serde(default)]
    pub ui: UiPrefs,
}

fn default_version() -> u32 {
    CONFIG_VERSION
}

fn default_true() -> bool {
    true
}

pub fn new_id() -> String {
    Uuid::new_v4().simple().to_string()
}

impl Default for AppConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl AppConfig {
    pub fn new() -> Self {
        Self {
            version: CONFIG_VERSION,
            connections: Vec::new(),
            jobs: Vec::new(),
            selected_connection_id: None,
            selected_job_id: None,
            ui: UiPrefs::default(),
        }
    }

    /// 首次运行时生成的默认配置：一个本地 Docker Kafka 连接 + 一个示例任务。
    pub fn seed_default() -> Self {
        let conn = Connection {
            id: new_id(),
            name: "本地 Kafka (Docker)".to_owned(),
            kind: BrokerKind::Kafka,
            kafka: KafkaConfig::default(),
            rabbitmq: RabbitMqConfig::default(),
        };
        let mut jobs = Vec::new();
        if let Some(sample) = find_sample_data() {
            jobs.push(MockJob {
                id: new_id(),
                name: "订单报文示例".to_owned(),
                connection_id: conn.id.clone(),
                data_file: sample.to_string_lossy().to_string(),
                topic: "mock-orders".to_owned(),
                exchange: String::new(),
                auto_declare: true,
                interval: Interval::OneSecond,
                auto_start: false,
            });
        }
        let selected_job_id = jobs.first().map(|j| j.id.clone());
        Self {
            version: CONFIG_VERSION,
            connections: vec![conn.clone()],
            jobs,
            selected_connection_id: Some(conn.id.clone()),
            selected_job_id,
            ui: UiPrefs::default(),
        }
    }

    /// 修正不一致的数据：去掉孤儿任务、裁剪空白、修正选中项。
    pub fn normalize(&mut self) {
        for c in &mut self.connections {
            c.name = trimmed(&c.name, "未命名连接");
            c.kafka.brokers = c.kafka.brokers.trim().to_owned();
            c.rabbitmq.host = trimmed(&c.rabbitmq.host, "localhost");
            c.rabbitmq.virtual_host = trimmed(&c.rabbitmq.virtual_host, "/");
            c.rabbitmq.username = c.rabbitmq.username.trim().to_owned();
            c.rabbitmq.management_url = c.rabbitmq.management_url.trim().to_owned();
        }
        let conn_ids: HashSet<String> = self.connections.iter().map(|c| c.id.clone()).collect();
        self.jobs.retain(|j| conn_ids.contains(&j.connection_id));
        for j in &mut self.jobs {
            j.name = trimmed(&j.name, "未命名任务");
            j.topic = j.topic.trim().to_owned();
            j.exchange = j.exchange.trim().to_owned();
            j.data_file = j.data_file.trim().to_owned();
        }
        if let Some(id) = &self.selected_connection_id {
            if !conn_ids.contains(id) {
                self.selected_connection_id = None;
            }
        }
        if self.selected_connection_id.is_none() {
            self.selected_connection_id = self.connections.first().map(|c| c.id.clone());
        }
        if let Some(id) = &self.selected_job_id {
            if !self.jobs.iter().any(|j| &j.id == id) {
                self.selected_job_id = None;
            }
        }
        if self.selected_job_id.is_none() {
            self.selected_job_id = self
                .jobs
                .iter()
                .find(|j| Some(&j.connection_id) == self.selected_connection_id.as_ref())
                .or_else(|| self.jobs.first())
                .map(|j| j.id.clone());
        }
        self.ui.normalize();
    }

    pub fn connection(&self, id: &str) -> Option<&Connection> {
        self.connections.iter().find(|c| c.id == id)
    }

    pub fn job(&self, id: &str) -> Option<&MockJob> {
        self.jobs.iter().find(|j| j.id == id)
    }

    pub fn jobs_of(&self, conn_id: &str) -> Vec<&MockJob> {
        self.jobs.iter().filter(|j| j.connection_id == conn_id).collect()
    }

    pub fn selected_connection(&self) -> Option<&Connection> {
        self.selected_connection_id
            .as_deref()
            .and_then(|id| self.connection(id))
    }

    pub fn selected_job(&self) -> Option<&MockJob> {
        self.selected_job_id.as_deref().and_then(|id| self.job(id))
    }

    /// 新建任务时使用的默认值（沿用最近一个任务的数据文件，方便复用）。
    pub fn job_template(&self, conn_id: &str, index: usize) -> MockJob {
        MockJob {
            id: new_id(),
            name: format!("新任务 {}", index),
            connection_id: conn_id.to_owned(),
            data_file: self
                .jobs
                .last()
                .map(|j| j.data_file.clone())
                .unwrap_or_default(),
            topic: String::new(),
            exchange: String::new(),
            auto_declare: true,
            interval: Interval::OneSecond,
            auto_start: false,
        }
    }

    pub fn upsert_connection(&mut self, conn: Connection) {
        let id = conn.id.clone();
        if let Some(existing) = self.connections.iter_mut().find(|c| c.id == id) {
            *existing = conn;
        } else {
            self.connections.push(conn);
        }
        self.selected_connection_id = Some(id);
    }

    /// 删除连接并级联删除其下所有任务，返回被删除的任务数量。
    pub fn remove_connection(&mut self, id: &str) -> usize {
        self.connections.retain(|c| c.id != id);
        let before = self.jobs.len();
        self.jobs.retain(|j| j.connection_id != id);
        let removed = before - self.jobs.len();
        self.normalize();
        removed
    }

    pub fn add_job(&mut self, job: MockJob) {
        self.selected_job_id = Some(job.id.clone());
        self.jobs.push(job);
    }

    /// 在原任务之后插入一个副本。
    pub fn duplicate_job(&mut self, id: &str) -> Option<&MockJob> {
        let idx = self.jobs.iter().position(|j| j.id == id)?;
        let mut copy = self.jobs[idx].clone();
        copy.id = new_id();
        copy.name = format!("{} 副本", copy.name);
        copy.auto_start = false;
        self.selected_job_id = Some(copy.id.clone());
        self.jobs.insert(idx + 1, copy);
        Some(&self.jobs[idx + 1])
    }

    pub fn remove_job(&mut self, id: &str) {
        self.jobs.retain(|j| j.id != id);
        self.normalize();
    }

    // -----------------------------------------------------------------------
    // 读写
    // -----------------------------------------------------------------------

    pub fn default_path() -> PathBuf {
        dirs::config_dir()
            .map(|d| d.join(APP_DIR_NAME).join("config.json"))
            .unwrap_or_else(|| PathBuf::from("config.json"))
    }

    /// 加载配置。文件不存在时生成默认配置并写入；文件损坏时备份原文件并回退到默认配置。
    /// 返回值第二项为需要提示给用户的信息。
    pub fn load(path: &Path) -> (AppConfig, Option<String>) {
        if !path.exists() {
            let mut cfg = Self::seed_default();
            cfg.normalize();
            if let Err(e) = cfg.save(path) {
                return (cfg, Some(format!("无法写入默认配置文件：{e}")));
            }
            return (cfg, None);
        }
        match fs::read_to_string(path) {
            Ok(text) => match serde_json::from_str::<AppConfig>(&text) {
                Ok(mut cfg) => {
                    cfg.normalize();
                    (cfg, None)
                }
                Err(e) => {
                    let mut cfg = Self::seed_default();
                    cfg.normalize();
                    let backup = backup_file(path);
                    let msg = match backup {
                        Some(b) => format!(
                            "配置文件解析失败（{e}），原文件已备份为 {}，现已使用默认配置",
                            b.display()
                        ),
                        None => format!("配置文件解析失败（{e}），现已使用默认配置"),
                    };
                    (cfg, Some(msg))
                }
            },
            Err(e) => {
                let mut cfg = Self::seed_default();
                cfg.normalize();
                (
                    cfg,
                    Some(format!("读取配置文件失败：{e}，现已使用默认配置")),
                )
            }
        }
    }

    /// 保存为 JSON：先写临时文件再原子替换，避免写入中断导致配置损坏。
    pub fn save(&self, path: &Path) -> Result<(), String> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("创建配置目录失败（{}）：{e}", parent.display()))?;
            }
        }
        let text = serde_json::to_string_pretty(self).map_err(|e| format!("序列化配置失败：{e}"))?;
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        fs::write(&tmp, text.as_bytes())
            .map_err(|e| format!("写入配置文件失败（{}）：{e}", tmp.display()))?;
        fs::rename(&tmp, path).map_err(|e| {
            let _ = fs::remove_file(&tmp);
            format!("替换配置文件失败（{}）：{e}", path.display())
        })?;
        Ok(())
    }
}

fn trimmed(s: &str, fallback: &str) -> String {
    let t = s.trim();
    if t.is_empty() {
        fallback.to_owned()
    } else {
        t.to_owned()
    }
}

/// 把损坏的配置文件备份为 xxx.bak-时间戳.json。
fn backup_file(path: &Path) -> Option<PathBuf> {
    let stem = path.file_stem()?.to_string_lossy().to_string();
    let ext = path
        .extension()
        .map(|e| format!(".{}", e.to_string_lossy()))
        .unwrap_or_default();
    let ts = chrono::Local::now().format("%Y%m%d-%H%M%S");
    let backup = path.with_file_name(format!("{stem}.bak-{ts}{ext}"));
    fs::copy(path, &backup).ok().map(|_| backup)
}

/// 查找随程序附带的示例数据（工作目录或可执行文件附近）。
fn find_sample_data() -> Option<PathBuf> {
    let rel = Path::new("sample-data").join("orders.txt");
    let mut candidates = Vec::new();
    if let Ok(cwd) = std::env::current_dir() {
        candidates.push(cwd.join(&rel));
    }
    if let Ok(exe) = std::env::current_exe() {
        // macOS .app 包：可执行文件在 Contents/MacOS/，示例数据放在 Contents/Resources/
        if let Some(mac_dir) = exe.parent() {
            candidates.push(mac_dir.join("..").join("Resources").join(&rel));
        }
        let mut dir = exe.parent();
        for _ in 0..4 {
            if let Some(d) = dir {
                candidates.push(d.join(&rel));
                dir = d.parent();
            }
        }
    }
    candidates
        .into_iter()
        .find(|p| p.is_file())
        .map(|p| pretty_path(&p))
}

/// 规范化路径并去掉 Windows 的 \\?\ 前缀，便于在界面上显示。
pub fn pretty_path(p: &Path) -> PathBuf {
    match fs::canonicalize(p) {
        Ok(c) => {
            let s = c.to_string_lossy();
            let s = s.strip_prefix(r"\\?\").unwrap_or(&s);
            PathBuf::from(s)
        }
        Err(_) => p.to_path_buf(),
    }
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn conn(id: &str) -> Connection {
        Connection {
            id: id.to_owned(),
            name: format!("连接 {id}"),
            kind: BrokerKind::Kafka,
            kafka: KafkaConfig::default(),
            rabbitmq: RabbitMqConfig::default(),
        }
    }

    fn rabbit_conn(id: &str) -> Connection {
        Connection {
            id: id.to_owned(),
            name: format!("RabbitMQ {id}"),
            kind: BrokerKind::RabbitMq,
            kafka: KafkaConfig::default(),
            rabbitmq: RabbitMqConfig::default(),
        }
    }

    fn job(id: &str, conn_id: &str) -> MockJob {
        MockJob {
            id: id.to_owned(),
            name: format!("任务 {id}"),
            connection_id: conn_id.to_owned(),
            data_file: "data.txt".to_owned(),
            topic: "t".to_owned(),
            exchange: String::new(),
            auto_declare: true,
            interval: Interval::OneSecond,
            auto_start: false,
        }
    }

    #[test]
    fn broker_kind_serde_and_labels() {
        assert_eq!(serde_json::to_string(&BrokerKind::Kafka).unwrap(), r#""kafka""#);
        assert_eq!(serde_json::to_string(&BrokerKind::RabbitMq).unwrap(), r#""rabbitmq""#);
        assert_eq!(serde_json::from_str::<BrokerKind>(r#""rabbitmq""#).unwrap(), BrokerKind::RabbitMq);
        assert_eq!(BrokerKind::RabbitMq.label(), "RabbitMQ");
        assert_eq!(BrokerKind::Kafka.target_label(), "Topic");
        assert_eq!(BrokerKind::RabbitMq.target_label(), "Routing Key");
        assert_eq!(BrokerKind::Kafka.target_collection_label(), "Topic");
        assert_eq!(BrokerKind::RabbitMq.target_collection_label(), "队列");
        assert_eq!(BrokerKind::Kafka.default_connection_name(0), "本地 Kafka");
        assert_eq!(BrokerKind::Kafka.default_connection_name(2), "Kafka 连接 3");
        assert_eq!(BrokerKind::RabbitMq.default_connection_name(0), "本地 RabbitMQ");
        assert_eq!(BrokerKind::RabbitMq.default_connection_name(1), "RabbitMQ 连接 2");
        assert_eq!(BrokerKind::ALL, &[BrokerKind::Kafka, BrokerKind::RabbitMq]);
    }

    #[test]
    fn rabbitmq_config_summary_endpoint_and_management_url() {
        let mut cfg = RabbitMqConfig::default();
        assert_eq!(cfg.endpoint(), "amqp://localhost:5672/%2F");
        assert_eq!(cfg.summary(), "localhost:5672");
        assert_eq!(cfg.management_base_url(), "http://localhost:15672");
        assert_eq!(rabbit_conn("c").summary(), "localhost:5672");

        cfg.tls = true;
        cfg.port = 0;
        cfg.virtual_host = "pay/prod".to_owned();
        cfg.host = " mq.example.com ".to_owned();
        assert_eq!(cfg.effective_port(), DEFAULT_RABBITMQ_TLS_PORT);
        assert_eq!(cfg.endpoint(), "amqps://mq.example.com:5671/pay%2Fprod");
        assert_eq!(cfg.summary(), "mq.example.com:5671  [vhost pay/prod]  [AMQPS]");
        assert_eq!(cfg.management_base_url(), "https://mq.example.com:15672");

        cfg.management_url = " https://mq.example.com:15673/ ".to_owned();
        assert_eq!(cfg.management_base_url(), "https://mq.example.com:15673");

        assert_eq!(encode_vhost("/"), "%2F");
        assert_eq!(encode_vhost("订单"), "%E8%AE%A2%E5%8D%95");
        assert_eq!(encode_vhost("pay-prod_1.v~2"), "pay-prod_1.v~2");

        // 空白 vhost 视为默认 "/"
        cfg.virtual_host = "  ".to_owned();
        assert_eq!(cfg.vhost(), "/");
        assert_eq!(cfg.endpoint(), "amqps://mq.example.com:5671/%2F");
    }

    #[test]
    fn rabbitmq_config_json_roundtrip_and_legacy_compat() {
        let mut cfg = AppConfig::new();
        let mut c = rabbit_conn("r1");
        c.rabbitmq.virtual_host = "pay".to_owned();
        c.rabbitmq.username = "app".to_owned();
        c.rabbitmq.password = "secret".to_owned();
        cfg.connections.push(c);
        let mut j = job("j1", "r1");
        j.exchange = "orders".to_owned();
        j.auto_declare = false;
        cfg.jobs.push(j);
        let json = serde_json::to_string_pretty(&cfg).unwrap();
        let back: AppConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(back, cfg);

        // 旧版本配置（没有 rabbitmq / exchange / auto_declare 字段）仍可加载
        let legacy: AppConfig = serde_json::from_str(
            r#"{"connections":[{"id":"c","name":"n","kind":"kafka","kafka":{"brokers":"localhost:9092"}}],
                "jobs":[{"id":"j","name":"t","connection_id":"c","data_file":"d.txt","topic":"t"}]}"#,
        )
        .unwrap();
        assert_eq!(legacy.connections[0].rabbitmq, RabbitMqConfig::default());
        assert_eq!(legacy.jobs[0].exchange, "");
        assert!(legacy.jobs[0].auto_declare, "省略 auto_declare 时默认为 true");

        // RabbitMQ 连接可以省略 kafka 字段，rabbitmq 块里省略的字段取默认值
        let rabbit: Connection = serde_json::from_str(
            r#"{"id":"c","name":"n","kind":"rabbitmq","rabbitmq":{"host":"127.0.0.1","virtual_host":"pay"}}"#,
        )
        .unwrap();
        assert_eq!(rabbit.kind, BrokerKind::RabbitMq);
        assert_eq!(rabbit.rabbitmq.host, "127.0.0.1");
        assert_eq!(rabbit.rabbitmq.virtual_host, "pay");
        assert_eq!(rabbit.rabbitmq.port, DEFAULT_RABBITMQ_PORT);
        assert_eq!(rabbit.rabbitmq.username, "guest");
        assert_eq!(rabbit.kafka, KafkaConfig::default());

        // normalize 补齐空白字段
        let mut n = rabbit.clone();
        n.rabbitmq.host = "  ".to_owned();
        n.rabbitmq.virtual_host = String::new();
        n.rabbitmq.management_url = " http://x:15672 ".to_owned();
        let mut app = AppConfig::new();
        app.connections.push(n);
        app.normalize();
        let c = &app.connections[0];
        assert_eq!(c.rabbitmq.host, "localhost");
        assert_eq!(c.rabbitmq.virtual_host, "/");
        assert_eq!(c.rabbitmq.management_url, "http://x:15672");
    }

    #[test]
    fn interval_serde_roundtrip() {
        for (json, iv) in [
            ("\"500ms\"", Interval::HalfSecond),
            ("\"1s\"", Interval::OneSecond),
            ("\"2s\"", Interval::TwoSeconds),
            ("\"5s\"", Interval::FiveSeconds),
        ] {
            assert_eq!(serde_json::to_string(&iv).unwrap(), json);
            assert_eq!(serde_json::from_str::<Interval>(json).unwrap(), iv);
        }
        let custom = Interval::Custom { millis: 300 };
        assert_eq!(
            serde_json::to_string(&custom).unwrap(),
            r#"{"custom":{"millis":300}}"#
        );
        assert_eq!(
            serde_json::from_str::<Interval>(r#"{"custom":{"millis":300}}"#).unwrap(),
            custom
        );
    }

    #[test]
    fn interval_millis_mapping() {
        assert_eq!(Interval::from_millis(500), Interval::HalfSecond);
        assert_eq!(Interval::from_millis(1000), Interval::OneSecond);
        assert_eq!(Interval::from_millis(2000), Interval::TwoSeconds);
        assert_eq!(Interval::from_millis(5000), Interval::FiveSeconds);
        assert_eq!(Interval::from_millis(300), Interval::Custom { millis: 300 });
        for ms in [1u64, 300, 500, 1000, 2000, 5000, 86_400_000] {
            assert_eq!(Interval::from_millis(ms).millis(), ms);
        }
        assert_eq!(Interval::Custom { millis: 300 }.label(), "自定义 · 300 ms");
        assert_eq!(Interval::HalfSecond.label(), "0.5 秒");
        assert_eq!(Interval::HalfSecond.describe(), "500 毫秒");
        assert_eq!(Interval::FiveSeconds.describe(), "5 秒");
    }

    #[test]
    fn app_config_json_roundtrip() {
        let mut cfg = AppConfig::new();
        cfg.connections.push(conn("c1"));
        let mut j = job("j1", "c1");
        j.interval = Interval::Custom { millis: 250 };
        j.auto_start = true;
        cfg.jobs.push(j);
        cfg.selected_connection_id = Some("c1".to_owned());
        cfg.selected_job_id = Some("j1".to_owned());

        let json = serde_json::to_string_pretty(&cfg).unwrap();
        let back: AppConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(back, cfg);

        // 精简写法（省略有默认值的字段）也能解析
        let minimal: AppConfig = serde_json::from_str(
            r#"{"connections":[{"id":"c","name":"n","kind":"kafka","kafka":{"brokers":"localhost:9092"}}]}"#,
        )
        .unwrap();
        assert_eq!(minimal.version, CONFIG_VERSION);
        assert_eq!(minimal.connections.len(), 1);
        assert_eq!(
            minimal.connections[0].kafka.security_protocol,
            SecurityProtocol::Plaintext
        );
        assert!(minimal.jobs.is_empty());
        // 反序列化本身不做修正，normalize() 之后才会补齐选中项
        assert_eq!(minimal.selected_connection_id, None);
        let mut normalized = minimal;
        normalized.normalize();
        assert_eq!(normalized.selected_connection_id.as_deref(), Some("c"));
    }

    #[test]
    fn ui_prefs_serde_and_normalize() {
        // 默认值：跟随系统、分栏高度自适应
        let prefs = UiPrefs::default();
        assert_eq!(prefs.theme, ThemeMode::System);
        assert_eq!(prefs.bottom_pane_height, None);
        assert_eq!(serde_json::to_string(&prefs).unwrap(), r#"{"theme":"system"}"#);

        // 枚举与 JSON 字符串一一对应
        for (json, mode) in [
            (r#""system""#, ThemeMode::System),
            (r#""light""#, ThemeMode::Light),
            (r#""dark""#, ThemeMode::Dark),
        ] {
            assert_eq!(serde_json::to_string(&mode).unwrap(), json);
            assert_eq!(serde_json::from_str::<ThemeMode>(json).unwrap(), mode);
        }
        // 配置文件里的主题值无法识别时回退为跟随系统，而不是整个配置加载失败
        assert_eq!(
            serde_json::from_str::<ThemeMode>(r#""sepia""#).unwrap(),
            ThemeMode::System
        );

        // 带高度的往返
        let prefs = UiPrefs {
            theme: ThemeMode::Dark,
            bottom_pane_height: Some(480),
        };
        assert_eq!(
            serde_json::to_string(&prefs).unwrap(),
            r#"{"theme":"dark","bottom_pane_height":480}"#
        );
        let back: UiPrefs =
            serde_json::from_str(r#"{"theme":"dark","bottom_pane_height":480}"#).unwrap();
        assert_eq!(back, prefs);

        // 旧版本配置（没有 ui 字段）→ 默认值，行为与升级前一致
        let legacy: AppConfig = serde_json::from_str(
            r#"{"version":1,"connections":[],"jobs":[],"selected_connection_id":null,"selected_job_id":null}"#,
        )
        .unwrap();
        assert_eq!(legacy.ui, UiPrefs::default());
        // 只有部分字段也能解析
        let partial: AppConfig =
            serde_json::from_str(r#"{"connections":[],"ui":{"theme":"light"}}"#).unwrap();
        assert_eq!(partial.ui, UiPrefs { theme: ThemeMode::Light, bottom_pane_height: None });
        // 默认不序列化 None，保持配置文件精简
        assert!(!serde_json::to_string(&AppConfig::new()).unwrap().contains("bottom_pane_height"));

        // normalize 裁剪越界高度
        let mut cfg = AppConfig::new();
        cfg.ui.bottom_pane_height = Some(5);
        cfg.normalize();
        assert_eq!(cfg.ui.bottom_pane_height, Some(BOTTOM_PANE_MIN_HEIGHT));
        cfg.ui.bottom_pane_height = Some(999_999);
        cfg.normalize();
        assert_eq!(cfg.ui.bottom_pane_height, Some(BOTTOM_PANE_MAX_HEIGHT));
        cfg.ui.bottom_pane_height = Some(360);
        cfg.normalize();
        assert_eq!(cfg.ui.bottom_pane_height, Some(360));
    }

    #[test]
    fn normalize_drops_orphans_and_fixes_selection() {
        let mut cfg = AppConfig::new();
        let mut c = conn("c1");
        c.name = "  ".to_owned();
        cfg.connections.push(c);
        cfg.jobs.push(job("j1", "c1"));
        cfg.jobs.push(job("j2", "ghost")); // 所属连接不存在
        cfg.selected_connection_id = Some("ghost".to_owned());
        cfg.selected_job_id = Some("j2".to_owned());
        cfg.normalize();
        assert_eq!(cfg.connections[0].name, "未命名连接");
        assert_eq!(cfg.jobs.len(), 1);
        assert_eq!(cfg.selected_connection_id.as_deref(), Some("c1"));
        assert_eq!(cfg.selected_job_id.as_deref(), Some("j1"));
        assert_eq!(cfg.jobs_of("c1").len(), 1);
    }

    #[test]
    fn remove_connection_cascades_to_jobs() {
        let mut cfg = AppConfig::new();
        cfg.connections.push(conn("c1"));
        cfg.connections.push(conn("c2"));
        cfg.jobs.push(job("j1", "c1"));
        cfg.jobs.push(job("j2", "c1"));
        cfg.jobs.push(job("j3", "c2"));
        cfg.selected_connection_id = Some("c1".to_owned());
        cfg.selected_job_id = Some("j1".to_owned());
        assert_eq!(cfg.remove_connection("c1"), 2);
        assert_eq!(cfg.connections.len(), 1);
        assert_eq!(cfg.jobs.len(), 1);
        assert_eq!(cfg.jobs[0].id, "j3");
        assert_eq!(cfg.selected_connection_id.as_deref(), Some("c2"));
        assert_eq!(cfg.selected_job_id.as_deref(), Some("j3"));
    }

    #[test]
    fn duplicate_job_inserts_copy_with_new_id() {
        let mut cfg = AppConfig::new();
        cfg.connections.push(conn("c1"));
        let mut j = job("j1", "c1");
        j.auto_start = true;
        cfg.jobs.push(j);
        let copy = cfg.duplicate_job("j1").unwrap().clone();
        assert_ne!(copy.id, "j1");
        assert_eq!(copy.name, "任务 j1 副本");
        assert!(!copy.auto_start);
        assert_eq!(cfg.jobs.len(), 2);
        assert_eq!(cfg.selected_job_id.as_deref(), Some(copy.id.as_str()));
    }

    #[test]
    fn save_and_load_roundtrip_and_corrupt_recovery() {
        let dir = std::env::temp_dir().join(format!("mq-mock-hub-cfg-test-{}", std::process::id()));
        let path = dir.join("nested").join("config.json");
        let _ = std::fs::remove_dir_all(&dir);

        let mut cfg = AppConfig::new();
        cfg.connections.push(conn("c1"));
        cfg.jobs.push(job("j1", "c1"));
        cfg.selected_connection_id = Some("c1".to_owned());
        cfg.selected_job_id = Some("j1".to_owned());
        cfg.save(&path).expect("save creates parent dirs");
        let (loaded, warning) = AppConfig::load(&path);
        assert!(warning.is_none());
        assert_eq!(loaded, cfg);
        assert!(!path.with_extension("json.tmp").exists());

        // 损坏的配置：备份原文件并回退到默认配置，同时给出提示
        std::fs::write(&path, "{ not json").unwrap();
        let (fallback, warning) = AppConfig::load(&path);
        let warning = warning.expect("warning for corrupt file");
        assert!(warning.contains("解析失败"), "{warning}");
        assert!(!fallback.connections.is_empty());
        let backups: Vec<String> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|n| n.contains(".bak-"))
            .collect();
        assert_eq!(backups.len(), 1, "{backups:?}");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
