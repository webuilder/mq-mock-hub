//! 与 MQ 类型无关的「集群探测」入口：按连接类型把探测请求分发给 Kafka / RabbitMQ 的实现，
//! 再把结果整理成界面统一使用的 [`BrokerInfo`]（地址、节点、可发送目标列表等）。

use std::time::Duration;

use crate::config::{BrokerKind, Connection};
use crate::{kafka, rabbitmq};

/// 一次成功的「测试连接」/「刷新列表」得到的信息。
#[derive(Debug, Clone)]
pub struct BrokerInfo {
    pub kind: BrokerKind,
    /// 不含账号密码的连接地址：Kafka 为 broker 列表，RabbitMQ 为 amqp[s]://host:port/vhost
    pub endpoint: String,
    /// 服务端节点（Kafka 为 broker 列表，RabbitMQ 为单个节点 host:port）
    pub brokers: Vec<String>,
    /// 可发送的目标列表：Kafka 为 topic 名，RabbitMQ 为队列名（已排序）
    pub targets: Vec<String>,
    /// 补充说明，例如 RabbitMQ 管理接口不可用、无法列出队列
    pub hint: Option<String>,
    /// 左侧连接列表里「在线 ·」后面显示的文字，例如 "3 个 broker"
    pub health_label: String,
}

impl BrokerInfo {
    /// 「测试连接」成功后显示的一段话。
    pub fn summary(&self) -> String {
        let mut s = match self.kind {
            BrokerKind::Kafka => format!(
                "连接成功：{} 个 broker（{}），{} 个 topic",
                self.brokers.len(),
                self.brokers.join(", "),
                self.targets.len()
            ),
            BrokerKind::RabbitMq => format!(
                "连接成功：{}，{} 个队列",
                self.endpoint,
                self.targets.len()
            ),
        };
        if !self.targets.is_empty() {
            let shown = self
                .targets
                .iter()
                .take(8)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            s.push('：');
            s.push_str(&shown);
            if self.targets.len() > 8 {
                s.push_str(" …");
            }
        }
        if let Some(h) = &self.hint {
            s.push('（');
            s.push_str(h);
            s.push('）');
        }
        s
    }
}

/// 探测连接：验证地址 / 账号可用，并拉取可发送目标列表。失败返回面向用户的错误描述。
pub fn probe(conn: &Connection, timeout: Duration) -> Result<BrokerInfo, String> {
    match conn.kind {
        BrokerKind::Kafka => kafka::probe(&conn.kafka, timeout),
        BrokerKind::RabbitMq => rabbitmq::probe(&conn.rabbitmq, timeout),
    }
}

// ---------------------------------------------------------------------------
// 单元测试
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kafka_summary_keeps_original_format() {
        let mut targets: Vec<String> = (1..=10).map(|i| format!("t{i}")).collect();
        targets.sort();
        let info = BrokerInfo {
            kind: BrokerKind::Kafka,
            endpoint: "a:9092,b:9092".to_owned(),
            brokers: vec!["a:9092".to_owned(), "b:9092".to_owned()],
            targets,
            hint: None,
            health_label: "2 个 broker".to_owned(),
        };
        assert_eq!(
            info.summary(),
            "连接成功：2 个 broker（a:9092, b:9092），10 个 topic：t1, t10, t2, t3, t4, t5, t6, t7 …"
        );
        assert_eq!(info.summary().matches('…').count(), 1);
    }

    #[test]
    fn kafka_summary_without_topics() {
        let info = BrokerInfo {
            kind: BrokerKind::Kafka,
            endpoint: "a:9092".to_owned(),
            brokers: vec!["a:9092".to_owned()],
            targets: Vec::new(),
            hint: None,
            health_label: "1 个 broker".to_owned(),
        };
        assert_eq!(info.summary(), "连接成功：1 个 broker（a:9092），0 个 topic");
    }

    #[test]
    fn rabbitmq_summary_with_queues_and_hint() {
        let mut info = BrokerInfo {
            kind: BrokerKind::RabbitMq,
            endpoint: "amqp://localhost:5672/%2F".to_owned(),
            brokers: vec!["localhost:5672".to_owned()],
            targets: vec!["a".to_owned(), "b".to_owned()],
            hint: None,
            health_label: "localhost:5672".to_owned(),
        };
        assert_eq!(info.summary(), "连接成功：amqp://localhost:5672/%2F，2 个队列：a, b");

        info.targets.clear();
        info.hint = Some("管理接口不可用，无法列出队列".to_owned());
        assert_eq!(
            info.summary(),
            "连接成功：amqp://localhost:5672/%2F，0 个队列（管理接口不可用，无法列出队列）"
        );
    }
}
