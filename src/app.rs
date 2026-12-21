//! egui 图形界面。

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use egui::{Color32, Layout, RichText};

use crate::config::{self, AppConfig, BrokerKind, Connection, Interval, KafkaConfig, MockJob, SaslMechanism, SecurityProtocol};
use crate::kafka;
use crate::runner::{self, JobHandle, Level};
use crate::util;

const TOAST_DURATION: Duration = Duration::from_secs(6);
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// 数据文件预览的最短重新读取间隔（文件签名变化时会立即重读）
const PREVIEW_RELOAD: Duration = Duration::from_secs(3);
/// 首帧时主区域上半部分（任务列表 + 配置）占可用高度的比例；之后按实际内容高度自适应
const TOP_PANE_RATIO: f32 = 0.58;
/// 下半部分（运行状态 + 日志）的最小高度，保证日志始终有足够显示空间
const BOTTOM_PANE_MIN: f32 = 320.0;
/// 截图模式（环境变量 MQ_MOCK_HUB_SCREENSHOT）下，至少运行这么久后才截图
const SCREENSHOT_DELAY: Duration = Duration::from_secs(6);

/// 后台线程返回的结果（通过 mpsc 送回界面线程）。
enum AsyncResult {
    TestConnection {
        token: u64,
        result: Result<kafka::BrokerInfo, String>,
    },
    ClusterInfo {
        conn_id: String,
        result: Result<kafka::BrokerInfo, String>,
    },
}

struct ConnDialog {
    draft: Connection,
    editing: bool,
    testing: bool,
    test_token: Option<u64>,
    test_result: Option<Result<String, String>>,
    error: Option<String>,
}

enum Confirm {
    DeleteConnection(String),
    DeleteJob(String),
}

#[derive(Clone)]
struct FilePreview {
    signature: Option<(Option<SystemTime>, u64)>,
    loaded: Instant,
    result: Result<(usize, Vec<String>), String>,
}

pub struct App {
    cfg: AppConfig,
    cfg_path: PathBuf,
    dirty: bool,

    runtimes: HashMap<String, JobHandle>,
    pending_restart: HashSet<String>,
    fatal_reported: HashSet<String>,

    tx: Sender<AsyncResult>,
    rx: Receiver<AsyncResult>,
    next_token: u64,

    topics: HashMap<String, Vec<String>>,
    loading_topics: HashSet<String>,
    health: HashMap<String, Result<usize, String>>,

    conn_dialog: Option<ConnDialog>,
    confirm: Option<Confirm>,
    toast: Option<(String, Instant, bool)>,
    file_cache: HashMap<String, FilePreview>,
    last_custom_ms: u64,
    /// 上一帧测得的上半部分（任务列表 + 配置）内容高度，用于自适应分栏
    top_content_height: f32,

    frame: u64,
    started: Instant,
    screenshot: Option<PathBuf>,
    screenshot_requested: bool,
}

fn set_text_size(style: &mut egui::Style, id: egui::TextStyle, size: f32) {
    if let Some(font) = style.text_styles.get_mut(&id) {
        font.size = size;
    }
}

fn weak(text: impl Into<String>) -> RichText {
    RichText::new(text).weak()
}

fn weak_small(text: impl Into<String>) -> RichText {
    RichText::new(text).weak().small()
}

fn level_color(level: Level) -> Color32 {
    match level {
        Level::Info => Color32::LIGHT_BLUE,
        Level::Success => Color32::LIGHT_GREEN,
        Level::Error => Color32::LIGHT_RED,
    }
}

fn validate_connection(conn: &Connection) -> Result<(), String> {
    if conn.name.trim().is_empty() {
        return Err("请填写连接名称".to_owned());
    }
    if conn.kafka.broker_list().is_empty() {
        return Err("请填写 Kafka 地址，例如 localhost:9092".to_owned());
    }
    if conn.kafka.security_protocol.uses_ssl() && !kafka::SSL_SUPPORTED {
        return Err("当前构建未启用 SSL 支持，请使用 --features kafka-ssl 编译".to_owned());
    }
    if conn.kafka.security_protocol.uses_sasl() {
        match &conn.kafka.sasl {
            None => return Err("选择了 SASL 认证，请填写用户名和密码".to_owned()),
            Some(sasl) if sasl.username.trim().is_empty() => {
                return Err("SASL 用户名不能为空".to_owned())
            }
            _ => {}
        }
    }
    Ok(())
}

fn pick_data_file(current: &str) -> Option<String> {
    let mut dialog = rfd::FileDialog::new()
        .add_filter("文本文件", &["txt", "json", "jsonl", "ndjson", "log", "csv", "dat"])
        .add_filter("所有文件", &["*"]);
    let dir = Path::new(current)
        .parent()
        .filter(|p| p.is_dir())
        .map(Path::to_path_buf)
        .or_else(dirs::desktop_dir);
    if let Some(dir) = dir {
        dialog = dialog.set_directory(dir);
    }
    dialog.pick_file().map(|p| p.display().to_string())
}

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>, cfg_path: Option<PathBuf>) -> Self {
        Self::apply_styles(&cc.egui_ctx);
        Self::init(cfg_path)
    }

    /// 字号、间距等样式设置。只依赖 egui 的 Context，与窗口、事件循环无关。
    fn apply_styles(ctx: &egui::Context) {
        ctx.all_styles_mut(|style| {
            set_text_size(style, egui::TextStyle::Body, 15.0);
            set_text_size(style, egui::TextStyle::Button, 14.5);
            set_text_size(style, egui::TextStyle::Small, 12.5);
            set_text_size(style, egui::TextStyle::Monospace, 13.0);
            set_text_size(style, egui::TextStyle::Heading, 20.0);
            style.spacing.item_spacing = egui::vec2(8.0, 6.0);
        });
    }

    /// 加载配置并构造应用状态。不依赖 eframe，因此可以在单元测试里直接构造。
    fn init(cfg_path: Option<PathBuf>) -> Self {
        let cfg_path = cfg_path.unwrap_or_else(AppConfig::default_path);
        let (cfg, warning) = AppConfig::load(&cfg_path);

        let (tx, rx) = mpsc::channel();
        let mut app = App {
            cfg,
            cfg_path,
            dirty: false,
            runtimes: HashMap::new(),
            pending_restart: HashSet::new(),
            fatal_reported: HashSet::new(),
            tx,
            rx,
            next_token: 0,
            topics: HashMap::new(),
            loading_topics: HashSet::new(),
            health: HashMap::new(),
            conn_dialog: None,
            confirm: None,
            toast: None,
            file_cache: HashMap::new(),
            last_custom_ms: 300,
            top_content_height: 0.0,
            frame: 0,
            started: Instant::now(),
            screenshot: std::env::var("MQ_MOCK_HUB_SCREENSHOT")
                .ok()
                .map(PathBuf::from)
                .filter(|p| !p.as_os_str().is_empty()),
            screenshot_requested: false,
        };

        if let Some(w) = warning {
            app.toast_error(w);
        }
        if app.cfg.connections.is_empty() {
            app.open_new_connection_dialog();
        }
        for conn in app.cfg.connections.clone() {
            app.probe_connection(&conn);
        }
        let ids: Vec<String> = app
            .cfg
            .jobs
            .iter()
            .filter(|j| j.auto_start)
            .map(|j| j.id.clone())
            .collect();
        for id in ids {
            app.start_job(&id, false);
        }
        app
    }

    // -----------------------------------------------------------------------
    // 小工具
    // -----------------------------------------------------------------------

    fn toast_ok(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), Instant::now(), false));
    }

    fn toast_error(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), Instant::now(), true));
    }

    fn is_running(&self, id: &str) -> bool {
        self.runtimes.get(id).map(|r| r.is_running()).unwrap_or(false)
    }

    fn running_count(&self) -> usize {
        self.runtimes.values().filter(|r| r.is_running()).count()
    }

    fn refreshing_topics(&self, conn_id: &str) -> bool {
        self.loading_topics.contains(conn_id)
    }

    fn busy(&self) -> bool {
        self.runtimes.values().any(|r| r.is_running())
            || !self.loading_topics.is_empty()
            || self.conn_dialog.as_ref().map(|d| d.testing).unwrap_or(false)
            || self.toast.is_some()
            || self.screenshot.is_some()
    }

    /// (运行中, 状态文字, 颜色, 已发送, 失败)
    fn job_runtime_summary(&self, id: &str) -> (bool, &'static str, Color32, u64, u64) {
        match self.runtimes.get(id) {
            None => (false, "未启动", Color32::GRAY, 0, 0),
            Some(rt) => {
                let s = rt.snapshot();
                if rt.is_running() {
                    if self.pending_restart.contains(id) {
                        (true, "重启中…", Color32::YELLOW, s.sent, s.failed)
                    } else {
                        (true, "运行中", Color32::LIGHT_GREEN, s.sent, s.failed)
                    }
                } else if s.fatal {
                    if s.started_at.is_none() {
                        (false, "启动失败", Color32::LIGHT_RED, s.sent, s.failed)
                    } else {
                        (false, "异常停止", Color32::LIGHT_RED, s.sent, s.failed)
                    }
                } else {
                    (false, "已停止", Color32::GRAY, s.sent, s.failed)
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // 任务 / 连接操作
    // -----------------------------------------------------------------------

    fn start_job(&mut self, id: &str, announce: bool) {
        if self.is_running(id) {
            return;
        }
        let Some(job) = self.cfg.job(id).cloned() else {
            return;
        };
        let Some(conn) = self.cfg.connection(&job.connection_id).cloned() else {
            self.runtimes.insert(
                id.to_owned(),
                JobHandle::failed(format!(
                    "任务「{}」所属的连接不存在，请重新选择所属连接",
                    job.name
                )),
            );
            return;
        };
        match runner::spawn(job.clone(), conn) {
            Ok(handle) => {
                self.runtimes.insert(id.to_owned(), handle);
                self.fatal_reported.remove(id);
                if announce {
                    self.toast_ok(format!("任务「{}」已启动", job.name));
                }
            }
            Err(e) => {
                self.toast_error(e.clone());
                self.runtimes.insert(
                    id.to_owned(),
                    JobHandle::failed(format!("任务「{}」启动失败：{e}", job.name)),
                );
            }
        }
    }

    fn stop_job(&mut self, id: &str) {
        if let Some(rt) = self.runtimes.get(id) {
            if rt.is_running() {
                rt.stop();
                if let Some(job) = self.cfg.job(id) {
                    self.toast_ok(format!("正在停止任务「{}」…", job.name));
                }
            }
        }
    }

    fn restart_job(&mut self, id: &str) {
        let running = self.is_running(id);
        if running {
            if let Some(rt) = self.runtimes.get(id) {
                rt.stop();
            }
            self.pending_restart.insert(id.to_owned());
            if let Some(job) = self.cfg.job(id) {
                self.toast_ok(format!("正在重启任务「{}」…", job.name));
            }
        } else {
            self.start_job(id, true);
        }
    }

    fn delete_job(&mut self, id: &str) {
        let name = self.cfg.job(id).map(|j| j.name.clone()).unwrap_or_default();
        if let Some(rt) = self.runtimes.remove(id) {
            rt.stop();
        }
        self.pending_restart.remove(id);
        self.fatal_reported.remove(id);
        self.cfg.remove_job(id);
        self.dirty = true;
        self.toast_ok(format!("任务「{name}」已删除"));
    }

    fn delete_connection(&mut self, id: &str) {
        let name = self.cfg.connection(id).map(|c| c.name.clone()).unwrap_or_default();
        let job_ids: Vec<String> = self
            .cfg
            .jobs_of(id)
            .iter()
            .map(|j| j.id.clone())
            .collect();
        for jid in job_ids {
            if let Some(rt) = self.runtimes.remove(&jid) {
                rt.stop();
            }
            self.pending_restart.remove(&jid);
            self.fatal_reported.remove(&jid);
        }
        let removed = self.cfg.remove_connection(id);
        self.topics.remove(id);
        self.health.remove(id);
        self.loading_topics.remove(id);
        self.dirty = true;
        if removed > 0 {
            self.toast_ok(format!("连接「{name}」及其下 {removed} 个任务已删除"));
        } else {
            self.toast_ok(format!("连接「{name}」已删除"));
        }
    }

    fn create_job(&mut self) {
        let Some(conn_id) = self.cfg.selected_connection_id.clone() else {
            self.toast_error("请先在左侧新建并选择一个 MQ 连接");
            self.open_new_connection_dialog();
            return;
        };
        let n = self.cfg.jobs.len() + 1;
        let job = self.cfg.job_template(&conn_id, n);
        self.cfg.add_job(job);
        self.dirty = true;
        self.toast_ok("已创建任务，请填写数据文件与 Topic 后启动");
    }

    fn duplicate_job(&mut self, id: &str) {
        if self.cfg.duplicate_job(id).is_some() {
            self.dirty = true;
            self.toast_ok("已复制任务，新任务默认不自动运行");
        }
    }

    fn select_connection(&mut self, id: String) {
        self.cfg.selected_connection_id = Some(id.clone());
        let current_ok = self
            .cfg
            .selected_job()
            .map(|j| j.connection_id == id)
            .unwrap_or(false);
        if !current_ok {
            self.cfg.selected_job_id = self
                .cfg
                .jobs
                .iter()
                .find(|j| j.connection_id == id)
                .map(|j| j.id.clone());
        }
        self.dirty = true;
    }

    fn stop_all_blocking(&mut self) {
        for rt in self.runtimes.values() {
            rt.stop();
        }
        let deadline = Instant::now() + Duration::from_secs(6);
        while Instant::now() < deadline && self.runtimes.values().any(|r| r.is_running()) {
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn probe_connection(&mut self, conn: &Connection) {
        let conn_id = conn.id.clone();
        if self.loading_topics.contains(&conn_id) {
            return;
        }
        self.loading_topics.insert(conn_id.clone());
        let kafka_cfg = conn.kafka.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let result = kafka::probe(&kafka_cfg, PROBE_TIMEOUT);
            let _ = tx.send(AsyncResult::ClusterInfo { conn_id, result });
        });
    }

    fn refresh_topics(&mut self, conn_id: &str) {
        if let Some(conn) = self.cfg.connection(conn_id).cloned() {
            self.probe_connection(&conn);
        } else {
            self.toast_error("任务所属的连接不存在，无法刷新 Topic");
        }
    }

    fn start_connection_test(&mut self, dlg: &mut ConnDialog) {
        if let Err(e) = validate_connection(&dlg.draft) {
            dlg.test_result = Some(Err(e));
            return;
        }
        let token = self.next_token;
        self.next_token += 1;
        dlg.testing = true;
        dlg.test_token = Some(token);
        dlg.test_result = None;
        dlg.error = None;
        let kafka_cfg = dlg.draft.kafka.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let result = kafka::probe(&kafka_cfg, PROBE_TIMEOUT);
            let _ = tx.send(AsyncResult::TestConnection { token, result });
        });
    }

    fn open_new_connection_dialog(&mut self) {
        let count = self.cfg.connections.len();
        let brokers = self
            .cfg
            .selected_connection()
            .map(|c| c.kafka.brokers.clone())
            .unwrap_or_else(|| "localhost:9092".to_owned());
        self.conn_dialog = Some(ConnDialog {
            draft: Connection {
                id: config::new_id(),
                name: if count == 0 {
                    "本地 Kafka".to_owned()
                } else {
                    format!("Kafka 连接 {}", count + 1)
                },
                kind: BrokerKind::Kafka,
                kafka: KafkaConfig {
                    brokers,
                    ..Default::default()
                },
            },
            editing: false,
            testing: false,
            test_token: None,
            test_result: None,
            error: None,
        });
    }

    fn open_edit_connection_dialog(&mut self) {
        if let Some(conn) = self.cfg.selected_connection().cloned() {
            self.conn_dialog = Some(ConnDialog {
                draft: conn,
                editing: true,
                testing: false,
                test_token: None,
                test_result: None,
                error: None,
            });
        }
    }

    // -----------------------------------------------------------------------
    // 配置文件
    // -----------------------------------------------------------------------

    fn save_config(&mut self) {
        match self.cfg.save(&self.cfg_path) {
            Ok(()) => {
                self.dirty = false;
                self.toast_ok(format!("配置已保存：{}", self.cfg_path.display()));
            }
            Err(e) => self.toast_error(e),
        }
    }

    fn save_config_as(&mut self) {
        let mut dialog = rfd::FileDialog::new()
            .add_filter("JSON 配置", &["json"])
            .set_file_name("mq-mock-hub.json");
        let dir = self
            .cfg_path
            .parent()
            .filter(|p| p.is_dir())
            .map(Path::to_path_buf)
            .or_else(dirs::document_dir);
        if let Some(dir) = dir {
            dialog = dialog.set_directory(dir);
        }
        let Some(mut picked) = dialog.save_file() else {
            return;
        };
        let is_json = picked
            .extension()
            .map(|e| e.to_string_lossy().eq_ignore_ascii_case("json"))
            .unwrap_or(false);
        if !is_json {
            picked.set_extension("json");
        }
        self.cfg_path = config::pretty_path(&picked);
        self.save_config();
    }

    /// 有未保存修改时询问：保存 / 放弃 / 取消。返回 true 表示可以继续。
    fn confirm_discard_or_save(&mut self) -> bool {
        if !self.dirty {
            return true;
        }
        let r = rfd::MessageDialog::new()
            .set_title("未保存的修改")
            .set_description("当前配置有未保存的修改，是否先保存？")
            .set_buttons(rfd::MessageButtons::YesNoCancel)
            .set_level(rfd::MessageLevel::Warning)
            .show();
        match r {
            rfd::MessageDialogResult::Yes => {
                self.save_config();
                !self.dirty
            }
            rfd::MessageDialogResult::No => true,
            _ => false,
        }
    }

    fn pick_and_load_config(&mut self) {
        if !self.confirm_discard_or_save() {
            return;
        }
        let mut dialog = rfd::FileDialog::new()
            .add_filter("JSON 配置", &["json"])
            .add_filter("所有文件", &["*"]);
        let dir = self
            .cfg_path
            .parent()
            .filter(|p| p.is_dir())
            .map(Path::to_path_buf)
            .or_else(dirs::document_dir);
        if let Some(dir) = dir {
            dialog = dialog.set_directory(dir);
        }
        let Some(picked) = dialog.pick_file() else {
            return;
        };
        let (cfg, warning) = AppConfig::load(&picked);
        self.apply_loaded_config(cfg, picked);
        if let Some(w) = warning {
            self.toast_error(w);
        } else {
            self.toast_ok(format!("已打开配置：{}", self.cfg_path.display()));
        }
    }

    fn apply_loaded_config(&mut self, cfg: AppConfig, path: PathBuf) {
        self.stop_all_blocking();
        self.runtimes.clear();
        self.pending_restart.clear();
        self.fatal_reported.clear();
        self.topics.clear();
        self.health.clear();
        self.loading_topics.clear();
        self.file_cache.clear();
        self.cfg_path = config::pretty_path(&path);
        self.cfg = cfg;
        self.dirty = false;
        for conn in self.cfg.connections.clone() {
            self.probe_connection(&conn);
        }
        let ids: Vec<String> = self
            .cfg
            .jobs
            .iter()
            .filter(|j| j.auto_start)
            .map(|j| j.id.clone())
            .collect();
        for id in ids {
            self.start_job(&id, false);
        }
    }

    // -----------------------------------------------------------------------
    // 每帧维护
    // -----------------------------------------------------------------------

    fn drain_async(&mut self) {
        while let Ok(res) = self.rx.try_recv() {
            match res {
                AsyncResult::TestConnection { token, result } => {
                    if let Some(d) = self.conn_dialog.as_mut() {
                        if d.test_token == Some(token) {
                            d.testing = false;
                            d.test_result = Some(match result {
                                Ok(info) => Ok(info.summary()),
                                Err(e) => Err(e),
                            });
                        }
                    }
                }
                AsyncResult::ClusterInfo { conn_id, result } => {
                    self.loading_topics.remove(&conn_id);
                    match result {
                        Ok(info) => {
                            self.topics.insert(conn_id.clone(), info.topics);
                            self.health.insert(conn_id, Ok(info.brokers.len()));
                        }
                        Err(e) => {
                            let selected = self.cfg.selected_connection_id.as_deref() == Some(conn_id.as_str());
                            self.health.insert(conn_id.clone(), Err(e.clone()));
                            if selected {
                                self.toast_error(format!("连接测试失败：{e}"));
                            }
                        }
                    }
                }
            }
        }
    }

    fn maintain(&mut self) {
        // 重启：等旧线程退出后再启动
        let mut restarts = Vec::new();
        for id in self.pending_restart.clone() {
            if !self.is_running(&id) {
                restarts.push(id);
            }
        }
        for id in restarts {
            self.pending_restart.remove(&id);
            self.start_job(&id, false);
        }

        // 致命错误只提示一次
        for id in self.runtimes.keys().cloned().collect::<Vec<_>>() {
            let Some(rt) = self.runtimes.get(&id) else {
                continue;
            };
            if rt.is_running() || self.fatal_reported.contains(&id) {
                continue;
            }
            let s = rt.snapshot();
            if s.fatal {
                self.fatal_reported.insert(id.clone());
                let name = self.cfg.job(&id).map(|j| j.name.clone()).unwrap_or_default();
                self.toast_error(format!(
                    "任务「{}」{}：{}",
                    name,
                    if s.started_at.is_none() { "启动失败" } else { "异常停止" },
                    s.last_error.unwrap_or_default()
                ));
            }
        }

        // 清理已删除任务的句柄
        let job_ids: HashSet<String> = self.cfg.jobs.iter().map(|j| j.id.clone()).collect();
        self.runtimes
            .retain(|id, rt| job_ids.contains(id) || rt.is_running());

        if let Some((_, at, _)) = &self.toast {
            if at.elapsed() > TOAST_DURATION {
                self.toast = None;
            }
        }
    }

    fn handle_hotkeys(&mut self, ctx: &egui::Context) {
        let mut save = false;
        let mut save_as = false;
        let mut open = false;
        ctx.input_mut(|i| {
            save_as = i.consume_key(egui::Modifiers::COMMAND | egui::Modifiers::SHIFT, egui::Key::S);
            save = i.consume_key(egui::Modifiers::COMMAND, egui::Key::S);
            open = i.consume_key(egui::Modifiers::COMMAND, egui::Key::O);
        });
        if save_as {
            save = false;
            self.save_config_as();
        }
        if save {
            self.save_config();
        }
        if open {
            self.pick_and_load_config();
        }
    }

    fn handle_screenshot_request(&mut self, ctx: &egui::Context) {
        if self.screenshot.is_none() || self.screenshot_requested {
            return;
        }
        if self.frame >= 30 && self.started.elapsed() >= SCREENSHOT_DELAY {
            self.screenshot_requested = true;
            ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot(egui::UserData::default()));
        }
    }

    fn handle_screenshot_event(&mut self, ctx: &egui::Context) {
        let Some(path) = self.screenshot.clone() else {
            return;
        };
        let shots: Vec<Arc<egui::ColorImage>> = ctx.input(|i| {
            i.events
                .iter()
                .filter_map(|e| match e {
                    egui::Event::Screenshot { image, .. } => Some(image.clone()),
                    _ => None,
                })
                .collect()
        });
        if let Some(img) = shots.into_iter().next() {
            if let Err(e) = util::save_png(&img, &path) {
                eprintln!("保存截图失败：{e}");
            }
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
    }

    // -----------------------------------------------------------------------
    // 绘制
    // -----------------------------------------------------------------------

    fn draw(&mut self, ctx: &egui::Context) {
        egui::TopBottomPanel::top("top_bar").show(ctx, |ui| self.ui_top_bar(ui));
        egui::SidePanel::left("side_connections")
            .resizable(true)
            .default_width(300.0)
            .width_range(230.0..=400.0)
            .show(ctx, |ui| self.ui_connection_panel(ui));
        egui::CentralPanel::default().show(ctx, |ui| self.ui_main(ui));
        self.ui_conn_dialog(ctx);
        self.ui_confirm_dialog(ctx);
        self.ui_toast(ctx);
    }

    fn ui_top_bar(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label(RichText::new("MQ Mock Hub").strong().size(20.0));
            ui.label(weak_small(format!("v{} · Kafka", env!("CARGO_PKG_VERSION"))));
            ui.separator();
            if ui.button("打开配置…").clicked() {
                self.pick_and_load_config();
            }
            if ui.button("保存配置").on_hover_text("快捷键 Ctrl+S").clicked() {
                self.save_config();
            }
            if ui.button("另存为…").on_hover_text("快捷键 Ctrl+Shift+S").clicked() {
                self.save_config_as();
            }
            if self.dirty {
                ui.label(RichText::new("有未保存的修改").small().color(Color32::YELLOW));
            } else {
                ui.label(weak_small("配置已保存"));
            }
            ui.with_layout(Layout::right_to_left(egui::Align::Center), |ui| {
                let running = self.running_count();
                if running > 0 {
                    ui.label(
                        RichText::new(format!("{running} 个任务运行中"))
                            .color(Color32::LIGHT_GREEN),
                    );
                }
                ui.label(weak_small(format!(
                    "任务 {} 个 · 连接 {} 个",
                    self.cfg.jobs.len(),
                    self.cfg.connections.len()
                )));
            });
        });
        ui.horizontal(|ui| {
            ui.label(weak_small("配置文件："));
            let color = ui.visuals().hyperlink_color;
            let resp = ui.add(
                egui::Label::new(
                    RichText::new(self.cfg_path.display().to_string())
                        .monospace()
                        .small()
                        .color(color),
                )
                .sense(egui::Sense::click()),
            );
            if resp.clicked() {
                util::open_in_file_manager(&self.cfg_path);
            }
            resp.on_hover_text("点击在文件管理器中显示配置文件（Ctrl+O 打开其它配置）");
        });
        ui.add_space(2.0);
    }

    fn ui_connection_panel(&mut self, ui: &mut egui::Ui) {
        ui.add_space(6.0);
        ui.horizontal(|ui| {
            ui.heading("MQ 连接");
            ui.with_layout(Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.small_button("+ 新建").clicked() {
                    self.open_new_connection_dialog();
                }
            });
        });
        ui.add_space(2.0);

        let selected = self.cfg.selected_connection_id.clone();
        let conns: Vec<Connection> = self.cfg.connections.clone();
        let mut clicked: Option<String> = None;
        if conns.is_empty() {
            ui.label(weak("还没有连接。点击「+ 新建」创建一个 Kafka 连接。"));
        }

        for conn in &conns {
            let is_sel = Some(&conn.id) == selected.as_ref();
            let jobs = self.cfg.jobs_of(&conn.id);
            let running = jobs.iter().filter(|j| self.is_running(&j.id)).count();
            let health = self.health.get(&conn.id).cloned();
            let refreshing = self.refreshing_topics(&conn.id);

            let fill = if is_sel {
                ui.visuals().selection.bg_fill.gamma_multiply(0.35)
            } else {
                Color32::TRANSPARENT
            };
            let stroke = if is_sel {
                ui.visuals().selection.stroke
            } else {
                egui::Stroke::NONE
            };
            let resp = egui::Frame::default()
                .fill(fill)
                .stroke(stroke)
                .corner_radius(6.0)
                .inner_margin(8.0)
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.horizontal(|ui| {
                        ui.label(RichText::new(&conn.name).strong().size(15.0));
                        ui.with_layout(Layout::right_to_left(egui::Align::Center), |ui| {
                            ui.label(RichText::new(conn.kind.label()).weak().small().monospace());
                        });
                    });
                    ui.add(
                        egui::Label::new(RichText::new(conn.kafka.summary()).weak().small().monospace())
                            .truncate(),
                    )
                    .on_hover_text(conn.kafka.summary());
                    ui.horizontal(|ui| {
                        ui.label(weak_small(format!("{} 个任务", jobs.len())));
                        if running > 0 {
                            ui.label(
                                RichText::new(format!("{running} 个运行中"))
                                    .small()
                                    .color(Color32::LIGHT_GREEN),
                            );
                        }
                        if refreshing {
                            ui.spinner();
                        } else {
                            match &health {
                                Some(Ok(n)) => ui.label(
                                    RichText::new(format!("在线 · {n} 个 broker"))
                                        .small()
                                        .color(Color32::LIGHT_GREEN),
                                ),
                                Some(Err(_)) => ui
                                    .label(RichText::new("无法连接").small().color(Color32::LIGHT_RED)),
                                None => ui.label(weak_small("未测试")),
                            };
                        }
                    });
                })
                .response;
            // egui::Frame 返回的 response 只带 Sense::hover()，clicked() 永远是 false，
            // 必须显式加上 Sense::click()，否则连接多于一个时根本无法切换选中。
            // 行内的标签本身只响应 hover，命中测试会落到整行，所以点在文字上同样生效。
            let resp = resp
                .interact(egui::Sense::click())
                .on_hover_cursor(egui::CursorIcon::PointingHand);
            let resp = if let Some(Err(e)) = &health {
                resp.on_hover_text(format!("连接测试失败：{e}"))
            } else {
                resp
            };
            if resp.clicked() {
                clicked = Some(conn.id.clone());
            }
            ui.add_space(4.0);
        }
        if let Some(id) = clicked {
            self.select_connection(id);
        }
        // 切换选中可能就发生在本帧，下面几个按钮要以切换后的选中项为准
        let selected = self.cfg.selected_connection_id.clone();

        ui.add_space(2.0);
        ui.horizontal_wrapped(|ui| {
            let has = selected.is_some();
            let sel = selected.clone();
            ui.add_enabled_ui(has, |ui| {
                if ui.button("编辑").clicked() {
                    self.open_edit_connection_dialog();
                }
                if ui.button("测试连接").clicked() {
                    if let Some(c) = self.cfg.connection(sel.as_deref().unwrap_or("")).cloned() {
                        self.probe_connection(&c);
                        self.toast_ok("正在测试连接…");
                    }
                }
                if ui.button("刷新 Topic").clicked() {
                    if let Some(id) = sel.as_deref() {
                        self.refresh_topics(id);
                    }
                }
                if ui.button("删除").clicked() {
                    if let Some(id) = sel.clone() {
                        self.confirm = Some(Confirm::DeleteConnection(id));
                    }
                }
            });
        });
    }

    /// 中央区域上下分栏：上半部分（任务列表 + 任务配置）高度按内容自适应（内容多时可滚动），
    /// 下半部分（运行状态 + 日志）占剩余高度且不小于 BOTTOM_PANE_MIN，日志填满，
    /// 任务运行时无需滚动即可看到输出。
    fn ui_main(&mut self, ui: &mut egui::Ui) {
        let total = ui.available_height();
        let natural = if self.top_content_height > 0.0 {
            self.top_content_height + 12.0
        } else {
            total * TOP_PANE_RATIO
        };
        let top_height = natural
            .max(240.0)
            .min((total - BOTTOM_PANE_MIN).max(240.0));
        let mut measured = 0.0;
        ui.vertical(|ui| {
            let out = egui::ScrollArea::vertical()
                .id_salt("main_scroll")
                .max_height(top_height)
                .auto_shrink([false; 2])
                .show(ui, |ui| {
                    ui.add_space(8.0);
                    self.ui_jobs_section(ui);
                    ui.add_space(14.0);
                    self.ui_job_config_section(ui);
                    ui.add_space(12.0);
                });
            measured = out.content_size.y;
            ui.add_space(6.0);
            ui.separator();
            ui.add_space(4.0);
            self.ui_runtime_section(ui);
            ui.add_space(4.0);
        });
        if measured > 0.0 {
            self.top_content_height = measured;
        }
    }

    fn ui_jobs_section(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("Mock 任务");
            if let Some(c) = self.cfg.selected_connection() {
                ui.label(weak(format!("（当前连接：{}）", c.name)));
            }
        });
        let jobs: Vec<MockJob> = self.cfg.jobs.clone();
        ui.horizontal(|ui| {
            if ui.button("+ 新建任务").clicked() {
                self.create_job();
            }
            let stopped_any = jobs.iter().any(|j| !self.is_running(&j.id));
            let running_any = jobs.iter().any(|j| self.is_running(&j.id));
            ui.add_enabled_ui(stopped_any, |ui| {
                if ui.button("启动全部").clicked() {
                    for j in &jobs {
                        self.start_job(&j.id, false);
                    }
                    self.toast_ok("已启动全部已停止的任务");
                }
            });
            ui.add_enabled_ui(running_any, |ui| {
                if ui.button("停止全部").clicked() {
                    for j in &jobs {
                        self.stop_job(&j.id);
                    }
                }
            });
            ui.with_layout(Layout::right_to_left(egui::Align::Center), |ui| {
                ui.label(weak_small(format!(
                    "共 {} 个任务，{} 个运行中",
                    jobs.len(),
                    self.running_count()
                )));
            });
        });

        if jobs.is_empty() {
            ui.label(weak(
                "暂无任务。点击「+ 新建任务」创建，每个任务指定一个数据文件和一个 Topic。",
            ));
            return;
        }

        let selected = self.cfg.selected_job_id.clone();
        egui::Frame::group(ui.style()).show(ui, |ui| {
            egui::Grid::new("jobs_grid")
                .num_columns(8)
                .striped(true)
                .spacing([12.0, 6.0])
                .min_col_width(48.0)
                .show(ui, |ui| {
                    for h in ["任务", "连接", "Topic", "间隔", "状态", "已发送", "失败", "操作"] {
                        ui.label(RichText::new(h).strong());
                    }
                    ui.end_row();
                    for job in &jobs {
                        let is_sel = Some(&job.id) == selected.as_ref();
                        let conn_name = self
                            .cfg
                            .connection(&job.connection_id)
                            .map(|c| c.name.clone())
                            .unwrap_or_else(|| "（连接已删除）".to_owned());
                        let (running, status_text, color, sent, failed) =
                            self.job_runtime_summary(&job.id);
                        let name_color = if is_sel {
                            ui.visuals().selection.stroke.color
                        } else {
                            ui.visuals().strong_text_color()
                        };
                        let resp = ui.add(egui::Button::selectable(
                            is_sel,
                            RichText::new(&job.name).strong().color(name_color),
                        ));
                        if resp.on_hover_text("点击选中任务，在下方编辑配置").clicked() {
                            self.cfg.selected_job_id = Some(job.id.clone());
                            self.dirty = true;
                        }
                        ui.label(&conn_name);
                        // 限定最大宽度：truncate 标签在 Grid 的尺寸探测帧里只报告最小宽度，
                        // 不限宽的话 Topic 列会一直被两侧列挤压
                        ui.allocate_ui_with_layout(egui::vec2(170.0, 0.0), Layout::left_to_right(egui::Align::Center), |ui| {
                            ui.add(egui::Label::new(RichText::new(&job.topic).monospace()).truncate())
                                .on_hover_text(job.topic.as_str());
                        });
                        ui.label(job.interval.label());
                        ui.horizontal(|ui| {
                            if self.pending_restart.contains(&job.id) {
                                ui.spinner();
                            }
                            ui.colored_label(color, status_text);
                        });
                        ui.label(sent.to_string());
                        if failed > 0 {
                            ui.colored_label(Color32::LIGHT_RED, failed.to_string());
                        } else {
                            ui.label(weak("0"));
                        }
                        ui.horizontal(|ui| {
                            if running {
                                if ui.small_button("停止").clicked() {
                                    self.stop_job(&job.id);
                                }
                            } else if ui.small_button("启动").clicked() {
                                self.start_job(&job.id, true);
                            }
                            if ui.small_button("删除").clicked() {
                                self.confirm = Some(Confirm::DeleteJob(job.id.clone()));
                            }
                        });
                        ui.end_row();
                    }
                });
        });
    }

    fn ui_job_config_section(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("任务配置");
            ui.label(weak_small("运行中的任务需先停止才能修改配置"));
        });
        let Some(idx) = self
            .cfg
            .selected_job_id
            .as_deref()
            .and_then(|id| self.cfg.jobs.iter().position(|j| j.id == id))
        else {
            ui.label(weak("请先在上方列表中选择或新建一个任务。"));
            return;
        };
        let original = self.cfg.jobs[idx].clone();
        let mut draft = original.clone();
        let running = self.is_running(&draft.id);
        let conns: Vec<(String, String)> = self
            .cfg
            .connections
            .iter()
            .map(|c| (c.id.clone(), c.name.clone()))
            .collect();

        ui.add_enabled_ui(!running, |ui| {
            egui::Grid::new("job_cfg_grid")
                .num_columns(2)
                .spacing([12.0, 8.0])
                .show(ui, |ui| {
                    ui.label("任务名称");
                    ui.add(
                        egui::TextEdit::singleline(&mut draft.name)
                            .desired_width(300.0)
                            .hint_text("例如：订单报文"),
                    );
                    ui.end_row();

                    ui.label("所属连接");
                    let current = conns
                        .iter()
                        .find(|(id, _)| id == &draft.connection_id)
                        .map(|(_, n)| n.clone())
                        .unwrap_or_else(|| "请选择连接".to_owned());
                    egui::ComboBox::from_id_salt(("job_conn", &draft.id))
                        .selected_text(current)
                        .show_ui(ui, |ui| {
                            ui.set_min_width(220.0);
                            if conns.is_empty() {
                                ui.label(weak("尚无连接，请先在左侧新建"));
                            }
                            for (id, name) in &conns {
                                ui.selectable_value(&mut draft.connection_id, id.clone(), name);
                            }
                        });
                    ui.end_row();

                    // Grid 单元格默认垂直居中；该行右侧含多行预览，标签改为顶部对齐
                    ui.with_layout(Layout::left_to_right(egui::Align::Min), |ui| {
                        ui.label("数据文件");
                    });
                    ui.vertical(|ui| {
                        ui.horizontal(|ui| {
                            ui.add(
                                egui::TextEdit::singleline(&mut draft.data_file)
                                    .desired_width(440.0)
                                    .hint_text("每行一条报文的文本文件（UTF-8）"),
                            );
                            if ui.button("浏览…").clicked() {
                                if let Some(p) = pick_data_file(&draft.data_file) {
                                    draft.data_file = p;
                                }
                            }
                            if ui.small_button("重新读取").clicked() {
                                self.file_cache.clear();
                            }
                        });
                        self.ui_file_preview(ui, &draft.data_file);
                    });
                    ui.end_row();

                    ui.label("Topic");
                    ui.horizontal(|ui| {
                        ui.add(
                            egui::TextEdit::singleline(&mut draft.topic)
                                .desired_width(220.0)
                                .hint_text("不存在时由集群自动创建"),
                        );
                        let empty = self
                            .topics
                            .get(&draft.connection_id)
                            .map(|t| t.is_empty())
                            .unwrap_or(true);
                        egui::ComboBox::from_id_salt(("job_topic_pick", &draft.id))
                            .selected_text(
                                RichText::new(if empty { "已有 Topic" } else { "选择已有 Topic" })
                                    .small(),
                            )
                            .show_ui(ui, |ui| {
                                ui.set_min_width(260.0);
                                let topics = self
                                    .topics
                                    .get(&draft.connection_id)
                                    .cloned()
                                    .unwrap_or_default();
                                if topics.is_empty() {
                                    ui.label(weak("暂无 Topic，请先点击刷新"));
                                }
                                for t in topics {
                                    ui.selectable_value(&mut draft.topic, t.clone(), t);
                                }
                            });
                        if self.refreshing_topics(&draft.connection_id) {
                            ui.spinner();
                        } else if ui.small_button("刷新").clicked() {
                            let cid = draft.connection_id.clone();
                            self.refresh_topics(&cid);
                        }
                    });
                    ui.end_row();

                    ui.label("发送间隔");
                    ui.horizontal(|ui| {
                        egui::ComboBox::from_id_salt(("job_interval", &draft.id))
                            .selected_text(draft.interval.label())
                            .show_ui(ui, |ui| {
                                ui.set_min_width(200.0);
                                ui.label(weak("预设"));
                                for p in Interval::PRESETS {
                                    ui.selectable_value(&mut draft.interval, *p, p.label());
                                }
                                ui.separator();
                                ui.label(weak("自定义"));
                                let custom = Interval::Custom {
                                    millis: self.last_custom_ms,
                                };
                                ui.selectable_value(&mut draft.interval, custom, "自定义（毫秒）…");
                            });
                        if let Interval::Custom { millis } = &mut draft.interval {
                            ui.label("每");
                            let resp = ui.add(
                                egui::DragValue::new(millis)
                                    .range(Interval::MIN_CUSTOM_MILLIS..=Interval::MAX_CUSTOM_MILLIS)
                                    .speed(10.0)
                                    .suffix(" ms"),
                            );
                            if resp.changed() {
                                self.last_custom_ms = *millis;
                            }
                            ui.label("毫秒发送一条");
                            for q in [100u64, 200, 500, 1000, 2000, 5000, 10000, 30000, 60000] {
                                if ui.small_button(format!("{q}")).clicked() {
                                    *millis = q;
                                    self.last_custom_ms = q;
                                }
                            }
                        } else {
                            ui.label(weak(format!("每 {} 发送一条", draft.interval.describe())));
                        }
                    });
                    ui.end_row();

                    ui.label("自动运行");
                    ui.checkbox(&mut draft.auto_start, "程序启动或加载配置时自动开始发送");
                    ui.end_row();

                    ui.label("说明");
                    ui.label(weak(
                        "数据文件按行依次发送，发到末尾后回到第一行循环；每条报文同步等待 broker 确认后才计时下一条。",
                    ));
                    ui.end_row();
                });
        });

        let job_id = draft.id.clone();
        if draft != original {
            if let Some(j) = self.cfg.jobs.get_mut(idx) {
                *j = draft;
            }
            self.dirty = true;
        }

        ui.add_space(6.0);
        ui.horizontal(|ui| {
            let running = self.is_running(&job_id);
            if running {
                if ui.button("停止任务").clicked() {
                    self.stop_job(&job_id);
                }
                if ui.button("重启任务").clicked() {
                    self.restart_job(&job_id);
                }
            } else {
                let job = self.cfg.job(&job_id).cloned();
                let ready = job
                    .as_ref()
                    .map(|j| !j.topic.trim().is_empty() && !j.data_file.trim().is_empty())
                    .unwrap_or(false);
                let btn = egui::Button::new(RichText::new("启动任务").strong());
                if ui
                    .add_enabled(ready, btn)
                    .on_disabled_hover_text("请先填写数据文件和 Topic")
                    .clicked()
                {
                    self.start_job(&job_id, true);
                }
            }
            if ui.button("复制任务").clicked() {
                self.duplicate_job(&job_id);
            }
            if ui.button("删除任务").clicked() {
                self.confirm = Some(Confirm::DeleteJob(job_id.clone()));
            }
        });
    }

    /// 数据文件预览：标题行显示报文行数与首行摘要，点击可展开前 5 行。
    fn ui_file_preview(&mut self, ui: &mut egui::Ui, path: &str) {
        let path = path.trim();
        if path.is_empty() {
            ui.label(weak_small("尚未选择数据文件"));
            return;
        }
        let sig = util::file_signature(Path::new(path));
        let need_reload = match self.file_cache.get(path) {
            Some(p) => p.signature != sig || p.loaded.elapsed() > PREVIEW_RELOAD,
            None => true,
        };
        if need_reload {
            let result = runner::load_lines(Path::new(path)).map(|lines| {
                let head: Vec<String> = lines.iter().take(5).map(|l| util::preview(l, 110)).collect();
                (lines.len(), head)
            });
            self.file_cache.insert(
                path.to_owned(),
                FilePreview {
                    signature: sig,
                    loaded: Instant::now(),
                    result,
                },
            );
        }
        let Some(p) = self.file_cache.get(path) else {
            return;
        };
        let header = match &p.result {
            Ok((count, head)) => {
                let text = if *count == 1 {
                    "共 1 行报文".to_owned()
                } else {
                    format!("共 {count} 行报文")
                };
                let first = head
                    .first()
                    .map(|l| format!(" · {}", util::preview(l, 60)))
                    .unwrap_or_default();
                RichText::new(format!("报文预览：{text}{first}"))
                    .small()
                    .strong()
                    .color(Color32::LIGHT_GREEN)
            }
            Err(e) => RichText::new(format!("报文预览：{e}"))
                .small()
                .color(Color32::LIGHT_RED),
        };
        // 闭包只借用缓存数据，不再借用 self，避免与界面的可变借用冲突
        egui::CollapsingHeader::new(header)
            .id_salt(("file_preview", path))
            .default_open(false)
            .show(ui, |ui| match &p.result {
                Err(e) => {
                    ui.colored_label(Color32::LIGHT_RED, weak_small(e.as_str()));
                }
                Ok((count, head)) => {
                    for (i, l) in head.iter().enumerate() {
                        ui.horizontal(|ui| {
                            ui.label(
                                RichText::new(format!("{:>3}", i + 1))
                                    .weak()
                                    .small()
                                    .monospace(),
                            );
                            ui.add(egui::Label::new(RichText::new(l).small().monospace()).truncate())
                                .on_hover_text(l.as_str());
                        });
                    }
                    if *count > head.len() {
                        ui.label(weak_small("…"));
                    }
                }
            });
    }

    fn ui_runtime_section(&mut self, ui: &mut egui::Ui) {
        let Some(job) = self.cfg.selected_job().cloned() else {
            return;
        };
        ui.horizontal(|ui| {
            ui.heading("运行状态");
            ui.label(weak(format!("任务「{}」 · Topic {}", job.name, job.topic)));
        });
        let Some(rt) = self.runtimes.get(&job.id) else {
            ui.label(weak(
                "任务尚未启动过。启动后这里会显示发送进度、最近报文和运行日志。",
            ));
            return;
        };
        let s = rt.snapshot();
        let running = rt.is_running();
        let (text, color) = if running {
            ("运行中", Color32::LIGHT_GREEN)
        } else if s.fatal {
            ("异常停止", Color32::LIGHT_RED)
        } else {
            ("已停止", Color32::GRAY)
        };
        ui.horizontal_wrapped(|ui| {
            ui.colored_label(color, RichText::new(text).strong().size(16.0));
            if let Some(t) = s.started_at {
                ui.label(format!("开始 {}", util::format_time(t)));
            }
            if let Some(t) = s.finished_at {
                ui.label(format!("结束 {}", util::format_time(t)));
            }
            if running {
                if let Some(t) = s.started_at {
                    ui.label(format!(
                        "已运行 {}",
                        util::format_duration(util::elapsed_since(t))
                    ));
                }
            }
        });
        ui.horizontal_wrapped(|ui| {
            ui.label("已发送");
            ui.strong(s.sent.to_string());
            ui.separator();
            ui.label("失败");
            if s.failed > 0 {
                ui.colored_label(Color32::LIGHT_RED, s.failed.to_string());
            } else {
                ui.strong("0");
            }
            ui.separator();
            ui.label("下一行");
            let total = s.total_lines.max(1);
            ui.strong(format!("{} / {}", (s.next_line + 1).min(total), total));
            ui.separator();
            ui.label("轮次");
            ui.strong(s.round.to_string());
            ui.separator();
            ui.label(weak(format!("间隔 {}", job.interval.label())));
        });
        if let Some(m) = &s.last_message {
            ui.horizontal(|ui| {
                ui.label("最近报文");
                ui.add(egui::Label::new(RichText::new(m).monospace().small()).truncate())
                    .on_hover_text(m.as_str());
            });
        }
        if let Some(e) = &s.last_error {
            ui.horizontal(|ui| {
                ui.colored_label(Color32::LIGHT_RED, "最近错误");
                ui.add(
                    egui::Label::new(RichText::new(e).small().color(Color32::LIGHT_RED)).truncate(),
                )
                .on_hover_text(e.as_str());
            });
        }
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label(RichText::new("运行日志").strong());
            ui.label(weak_small(format!(
                "最多保留 {} 条，自动滚动到底部",
                runner::MAX_LOG_LINES
            )));
        });
        egui::Frame::group(ui.style()).show(ui, |ui| {
            ui.style_mut().override_font_id = Some(egui::FontId::monospace(12.5));
            // 占满下半部分剩余高度（留出少量边距），但不小于 96px
            let log_height = (ui.available_height() - 4.0).max(96.0);
            egui::ScrollArea::vertical()
                .id_salt(("job_log", &job.id))
                .min_scrolled_height(96.0)
                .max_height(log_height)
                .stick_to_bottom(true)
                .auto_shrink([false; 2])
                .show(ui, |ui| {
                    if s.log.is_empty() {
                        ui.label(weak("（暂无日志）"));
                    }
                    for line in &s.log {
                        ui.horizontal(|ui| {
                            ui.label(
                                RichText::new(line.time.as_str()).weak().small().monospace(),
                            );
                            ui.add(
                                egui::Label::new(
                                    RichText::new(line.message.as_str())
                                        .small()
                                        .monospace()
                                        .color(level_color(line.level)),
                                )
                                .wrap(),
                            );
                        });
                    }
                });
        });
    }

    fn ui_conn_dialog(&mut self, ctx: &egui::Context) {
        let Some(mut dlg) = self.conn_dialog.take() else {
            return;
        };
        let mut open = true;
        let mut save = false;
        let mut cancel = false;

        let window = egui::Window::new("MQ 连接配置")
            .id(egui::Id::new("conn_dialog"))
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .open(&mut open);

        window.show(ctx, |ui| {
            ui.set_min_width(600.0);
            ui.add_space(4.0);
            egui::Grid::new("conn_dialog_grid")
                .num_columns(2)
                .spacing([12.0, 8.0])
                .show(ui, |ui| {
                    ui.label("名称");
                    ui.add(
                        egui::TextEdit::singleline(&mut dlg.draft.name)
                            .desired_width(400.0)
                            .hint_text("例如：本地 Kafka"),
                    );
                    ui.end_row();

                    ui.label("MQ 类型");
                    egui::ComboBox::from_id_salt("conn_kind")
                        .selected_text(dlg.draft.kind.label())
                        .show_ui(ui, |ui| {
                            ui.set_min_width(160.0);
                            for k in BrokerKind::ALL {
                                ui.selectable_value(&mut dlg.draft.kind, *k, k.label());
                            }
                        });
                    ui.label(weak_small("RocketMQ / RabbitMQ 等后续版本支持"));
                    ui.end_row();

                    ui.label("Kafka 地址");
                    ui.add(
                        egui::TextEdit::singleline(&mut dlg.draft.kafka.brokers)
                            .desired_width(400.0)
                            .hint_text("host:port，多个用英文逗号分隔"),
                    );
                    ui.end_row();
                    ui.label("");
                    ui.label(weak_small("例如 localhost:9092 或 10.0.0.1:9092,10.0.0.2:9092"));
                    ui.end_row();

                    ui.label("安全协议");
                    egui::ComboBox::from_id_salt("conn_security")
                        .selected_text(dlg.draft.kafka.security_protocol.label())
                        .show_ui(ui, |ui| {
                            ui.set_min_width(300.0);
                            for p in SecurityProtocol::ALL {
                                let enabled = !p.uses_ssl() || kafka::SSL_SUPPORTED;
                                let resp = ui.add_enabled(
                                    enabled,
                                    egui::Button::selectable(
                                        dlg.draft.kafka.security_protocol == *p,
                                        p.label(),
                                    ),
                                );
                                if resp.clicked() {
                                    dlg.draft.kafka.security_protocol = *p;
                                }
                                if !enabled {
                                    resp.on_disabled_hover_text(
                                        "当前构建未包含 SSL，需使用 --features kafka-ssl 编译",
                                    );
                                }
                            }
                        });
                    ui.end_row();

                    if dlg.draft.kafka.security_protocol.uses_sasl() {
                        if dlg.draft.kafka.sasl.is_none() {
                            dlg.draft.kafka.sasl = Some(Default::default());
                        }
                        let sasl = dlg.draft.kafka.sasl.as_mut().unwrap();
                        ui.label("SASL 机制");
                        egui::ComboBox::from_id_salt("conn_sasl_mech")
                            .selected_text(sasl.mechanism.label())
                            .show_ui(ui, |ui| {
                                ui.set_min_width(160.0);
                                for m in SaslMechanism::ALL {
                                    ui.selectable_value(&mut sasl.mechanism, *m, m.label());
                                }
                            });
                        ui.end_row();
                        ui.label("用户名");
                        ui.add(
                            egui::TextEdit::singleline(&mut sasl.username).desired_width(400.0),
                        );
                        ui.end_row();
                        ui.label("密码");
                        ui.add(
                            egui::TextEdit::singleline(&mut sasl.password)
                                .password(true)
                                .desired_width(400.0),
                        );
                        ui.end_row();
                    }
                });

            ui.add_space(8.0);
            ui.horizontal(|ui| {
                if ui.add_enabled(!dlg.testing, egui::Button::new("测试连接")).clicked() {
                    self.start_connection_test(&mut dlg);
                }
                if dlg.testing {
                    ui.spinner();
                    ui.label(weak("正在连接…"));
                } else if let Some(r) = &dlg.test_result {
                    match r {
                        Ok(m) => {
                            let resp = ui.colored_label(Color32::LIGHT_GREEN, m.as_str());
                            resp.on_hover_text(m.as_str());
                        }
                        Err(e) => {
                            ui.colored_label(Color32::LIGHT_RED, e.as_str());
                        }
                    }
                }
            });
            if let Some(e) = &dlg.error {
                ui.colored_label(Color32::LIGHT_RED, e.as_str());
            }
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                ui.label(weak(if dlg.editing {
                    "正在编辑已有连接"
                } else {
                    "新建连接"
                }));
                ui.with_layout(Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("保存").clicked() {
                        save = true;
                    }
                    // 不能用 ui.close()：Window 内部的 Collapsible 同样是 closable 的，
                    // ui.close() 会把窗口折叠成只剩标题栏（并持久化折叠状态），而不是关闭它
                    if ui.button("取消").clicked() {
                        cancel = true;
                    }
                });
            });
        });

        if save {
            match validate_connection(&dlg.draft) {
                Ok(()) => {
                    let conn = dlg.draft.clone();
                    self.cfg.upsert_connection(conn.clone());
                    self.dirty = true;
                    self.probe_connection(&conn);
                    self.toast_ok(format!("连接「{}」已保存", conn.name));
                    open = false;
                }
                Err(e) => dlg.error = Some(e),
            }
        }
        if cancel {
            open = false;
        }
        if open {
            self.conn_dialog = Some(dlg);
        }
    }

    fn ui_confirm_dialog(&mut self, ctx: &egui::Context) {
        let Some(confirm) = self.confirm.take() else {
            return;
        };
        let (title, message) = match &confirm {
            Confirm::DeleteConnection(id) => {
                let name = self
                    .cfg
                    .connection(id)
                    .map(|c| c.name.clone())
                    .unwrap_or_default();
                let n = self.cfg.jobs_of(id).len();
                let msg = if n > 0 {
                    format!(
                        "确定删除连接「{name}」？\n该连接下的 {n} 个任务会一并删除，运行中的任务将被停止。"
                    )
                } else {
                    format!("确定删除连接「{name}」？")
                };
                ("删除连接", msg)
            }
            Confirm::DeleteJob(id) => {
                let name = self.cfg.job(id).map(|j| j.name.clone()).unwrap_or_default();
                (
                    "删除任务",
                    format!("确定删除任务「{name}」？运行中的任务将被停止。"),
                )
            }
        };
        let mut open = true;
        let mut yes = false;
        let mut cancel = false;
        egui::Window::new(title)
            .id(egui::Id::new("confirm_dialog"))
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .open(&mut open)
            .show(ctx, |ui| {
                ui.set_min_width(400.0);
                ui.add_space(4.0);
                ui.label(message.as_str());
                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    if ui
                        .button(RichText::new("删除").strong().color(Color32::LIGHT_RED))
                        .clicked()
                    {
                        yes = true;
                    }
                    // 同上：不要用 ui.close()，否则窗口会被折叠而不是关闭
                    if ui.button("取消").clicked() {
                        cancel = true;
                    }
                });
            });
        if yes {
            match confirm {
                Confirm::DeleteConnection(id) => self.delete_connection(&id),
                Confirm::DeleteJob(id) => self.delete_job(&id),
            }
        } else {
            if cancel {
                open = false;
            }
            if open {
                self.confirm = Some(confirm);
            }
        }
    }

    fn ui_toast(&self, ctx: &egui::Context) {
        let Some((msg, at, is_err)) = &self.toast else {
            return;
        };
        if at.elapsed() > TOAST_DURATION {
            return;
        }
        let msg = msg.clone();
        let is_err = *is_err;
        egui::Area::new(egui::Id::new("toast"))
            .anchor(egui::Align2::RIGHT_BOTTOM, [-24.0, -24.0])
            .order(egui::Order::Foreground)
            .interactable(false)
            .show(ctx, |ui| {
                egui::Frame::popup(ui.style()).show(ui, |ui| {
                    ui.set_max_width(520.0);
                    ui.label(
                        RichText::new(msg).color(if is_err {
                            Color32::LIGHT_RED
                        } else {
                            Color32::LIGHT_GREEN
                        }),
                    );
                });
            });
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if ctx.input(|i| i.viewport().close_requested()) {
            // 窗口即将关闭：停止所有发送线程并保存配置（可能阻塞数秒）
            self.stop_all_blocking();
            if self.dirty {
                let _ = self.cfg.save(&self.cfg_path);
            }
        }
        self.frame += 1;
        self.handle_screenshot_event(ctx);
        self.drain_async();
        self.maintain();
        self.handle_hotkeys(ctx);
        self.draw(ctx);
        self.handle_screenshot_request(ctx);
        if self.busy() {
            ctx.request_repaint_after(Duration::from_millis(250));
        }
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use egui_kittest::{Harness, kittest::Queryable};

    /// 写一个没有任何连接和任务的临时配置文件，让应用以"首次使用"的状态启动
    ///（此时会自动弹出「MQ 连接配置」对话框）。
    fn empty_config() -> PathBuf {
        let path = std::env::temp_dir().join(format!("mq-mock-hub-test-{}.json", config::new_id()));
        std::fs::write(&path, r#"{"connections":[],"jobs":[]}"#).unwrap();
        path
    }

    /// 用完整的 draw 流程驱动 App；窗口开得足够大，保证对话框和侧边栏按钮都可见。
    fn harness(app: App) -> Harness<'static, App> {
        Harness::builder()
            .with_size(egui::vec2(1300.0, 900.0))
            .with_max_steps(16)
            .build_state(|ctx, app: &mut App| app.draw(ctx), app)
    }

    fn has_label(harness: &Harness<'_, App>, label: &str) -> bool {
        harness.query_by_label(label).is_some()
    }

    /// 回归测试：对话框里点「取消」后，再点「+ 新建」必须重新显示完整表单。
    ///
    /// 旧实现在「取消」里调用 ui.close()。egui::Window 内部自带一个 Collapsible，
    /// ui.close() 关闭的是它而不是 Window：窗口被"折叠"成只剩标题栏，而且折叠状态
    /// 被记住，同时 conn_dialog 也没有清掉，于是再点「+ 新建」看到的还是那个小窗口。
    #[test]
    fn cancel_connection_dialog_then_reopen_shows_full_form() {
        let cfg_path = empty_config();
        let app = App::init(Some(cfg_path.clone()));
        assert!(app.conn_dialog.is_some(), "空配置首次启动应自动打开新建连接对话框");

        let mut harness = harness(app);
        assert!(has_label(&harness, "保存"), "对话框应渲染出完整表单");

        harness.get_by_label("取消").click();
        harness.run();
        assert!(harness.state().conn_dialog.is_none(), "点「取消」后对话框应关闭");
        assert!(!has_label(&harness, "保存"), "关闭后不应再渲染对话框内容");

        harness.get_by_label("+ 新建").click();
        harness.run();
        assert!(harness.state().conn_dialog.is_some(), "点「+ 新建」应重新打开对话框");
        assert!(
            has_label(&harness, "保存"),
            "重新打开的对话框必须显示完整表单，而不是只剩标题栏"
        );

        let _ = std::fs::remove_file(&cfg_path);
    }

    #[test]
    fn cancel_confirm_dialog_closes_it() {
        let cfg_path = empty_config();
        let mut app = App::init(Some(cfg_path.clone()));
        app.conn_dialog = None;
        app.confirm = Some(Confirm::DeleteConnection(config::new_id()));
        let mut harness = harness(app);
        assert!(has_label(&harness, "取消"));

        harness.get_by_label("取消").click();
        harness.run();
        assert!(harness.state().confirm.is_none(), "点「取消」后确认框应关闭");
        assert!(!has_label(&harness, "取消"));

        let _ = std::fs::remove_file(&cfg_path);
    }

    /// 回归测试：左侧有多于一个连接时，点击某一行必须能切换选中项。
    ///
    /// 旧实现直接对 egui::Frame::show 的 response 调 clicked()，而该 response 只带
    /// Sense::hover()，永远不会"被点击"，于是选中项一直停在初始那一个，
    /// 编辑 / 测试连接 / 刷新 Topic / 删除也都只能作用于它。
    #[test]
    fn clicking_connection_row_switches_selection() {
        let path = std::env::temp_dir().join(format!("mq-mock-hub-test-{}.json", config::new_id()));
        std::fs::write(
            &path,
            r#"{
  "version": 1,
  "connections": [
    {"id": "c1", "name": "连接 A", "kind": "kafka",
     "kafka": {"brokers": "127.0.0.1:1", "security_protocol": "plaintext"}},
    {"id": "c2", "name": "连接 B", "kind": "kafka",
     "kafka": {"brokers": "127.0.0.1:2", "security_protocol": "plaintext"}}
  ],
  "jobs": [
    {"id": "j1", "name": "任务 A", "connection_id": "c1", "data_file": "", "topic": "a",
     "interval": "1s", "auto_start": false},
    {"id": "j2", "name": "任务 B", "connection_id": "c2", "data_file": "", "topic": "b",
     "interval": "1s", "auto_start": false}
  ],
  "selected_connection_id": "c1",
  "selected_job_id": "j1"
}"#,
        )
        .unwrap();

        let app = App::init(Some(path.clone()));
        assert_eq!(app.cfg.selected_connection_id.as_deref(), Some("c1"));

        fn selection(h: &Harness<'_, App>) -> (Option<String>, Option<String>) {
            (
                h.state().cfg.selected_connection_id.clone(),
                h.state().cfg.selected_job_id.clone(),
            )
        }

        /// 任务表格的「连接」列会渲染同名文本，这里取最靠左（侧栏）的那个节点。
        /// 用 step() 而不是 run()：侧栏的 spinner 每帧都请求重绘，run() 会一直跑到 max_steps。
        fn click_connection_row(h: &Harness<'_, App>, name: &str) {
            let row = h
                .query_all_by_label(name)
                .min_by(|a, b| a.rect().left().total_cmp(&b.rect().left()))
                .unwrap_or_else(|| panic!("界面上找不到连接「{name}」"));
            row.click();
        }

        let mut harness = harness(app);
        assert_eq!(selection(&harness), (Some("c1".into()), Some("j1".into())));

        click_connection_row(&harness, "连接 B");
        harness.step();
        assert_eq!(
            selection(&harness),
            (Some("c2".into()), Some("j2".into())),
            "点击「连接 B」后应切换选中到 B，并把选中任务切到 B 下的任务"
        );

        click_connection_row(&harness, "连接 A");
        harness.step();
        assert_eq!(
            selection(&harness),
            (Some("c1".into()), Some("j1".into())),
            "再点击「连接 A」应切回 A"
        );

        let _ = std::fs::remove_file(&path);
    }
}
