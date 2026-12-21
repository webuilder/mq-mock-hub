//! mq-mock-hub —— 向消息队列发送 mock 数据的桌面工具。
//!
//! 模块说明：
//! - config：连接 / 任务 / 间隔等数据模型，以及配置文件的读写
//! - kafka：librdkafka 客户端配置、生产者创建、集群元数据探测
//! - rabbitmq：lapin（AMQP 0-9-1）客户端封装、带 publisher confirm 的发送、管理接口列队列
//! - broker：与 MQ 类型无关的探测入口，把各 MQ 的探测结果整理成统一的 BrokerInfo
//! - runner：mock 任务的发送线程与运行状态（通过 Transport 抽象同时驱动 Kafka / RabbitMQ）
//! - fonts：中文字体加载
//! - icon：应用图标（窗口标题栏 / 任务栏）
//! - util：通用小工具
//! - app：egui 图形界面

pub mod app;
pub mod broker;
pub mod config;
pub mod fonts;
pub mod icon;
pub mod kafka;
pub mod rabbitmq;
pub mod runner;
pub mod util;
