//! egui 图形界面。

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use egui::{Color32, Layout, RichText};

use crate::broker::{self, BrokerInfo};
use crate::config::{
    self, AppConfig, BrokerKind, Connection, Interval, KafkaConfig, MockJob, RabbitMqConfig, SaslMechanism, SecurityProtocol, ThemeMode,
    BOTTOM_PANE_MAX_HEIGHT, BOTTOM_PANE_MIN_HEIGHT,
};
use crate::kafka;
use crate::rabbitmq;
use crate::runner::{self, JobHandle, Level};
use crate::util;

const TOAST_DURATION: Duration = Duration::from_secs(6);
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// 数据文件预览的最短重新读取间隔（文件签名变化时会立即重读）
const PREVIEW_RELOAD: Duration = Duration::from_secs(3);
/// 首帧时主区域上半部分（任务列表 + 配置）占可用高度的比例；之后按实际内容高度自适应
const TOP_PANE_RATIO: f32 = 0.58;
/// 自适应模式下上半部分（任务列表 + 配置）的最小高度
const TOP_PANE_MIN_HEIGHT: f32 = 240.0;
/// 自适应模式下半部分（运行状态 + 日志）的最小高度，保证日志始终有足够显示空间
const BOTTOM_PANE_MIN_AUTO: f32 = 320.0;
/// 自动模式下没有选中任务时下半部分的高度（此时只有一行提示，不需要给日志留空间）
const BOTTOM_PANE_IDLE_HEIGHT: f32 = 120.0;
/// 下半部分面板的 id；egui 把分隔条位置持久化在这个 id 下，每帧由我们写入目标高度
const RUNTIME_PANE_ID: &str = "runtime_pane";
/// 截图模式（环境变量 MQ_MOCK_HUB_SCREENSHOT）下，至少运行这么久后才截图
const SCREENSHOT_DELAY: Duration = Duration::from_secs(6);

/// 后台线程返回的结果（通过 mpsc 送回界面线程）。
enum AsyncResult {
    TestConnection {
        token: u64,
        result: Result<BrokerInfo, String>,
    },
    ClusterInfo {
        conn_id: String,
        result: Result<BrokerInfo, String>,
    },
}

struct ConnDialog {
    draft: Connection,
    editing: bool,
    /// 新建时的默认名称：切换 MQ 类型时，名称还是（或沿用）默认值就跟着换；编辑已有连接时为空
    default_name: String,
    /// 新建连接在列表中的序号（用于生成默认名称）；编辑时为 None
    new_index: Option<usize>,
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
    /// 连接探测结果：Ok 为「在线 · …」后面的文字（如 “3 个 broker” / “localhost:5672”），Err 为错误描述
    health: HashMap<String, Result<String, String>>,

    conn_dialog: Option<ConnDialog>,
    confirm: Option<Confirm>,
    toast: Option<(String, Instant, bool)>,
    file_cache: HashMap<String, FilePreview>,
    last_custom_ms: u64,
    /// 上一帧测得的上半部分（任务列表 + 配置）内容高度，用于自适应分栏
    top_content_height: f32,
    /// 已经应用到 egui 的主题；与 cfg.ui.theme 不一致时才重新设置
    theme_applied: Option<ThemeMode>,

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

/// 语义色。egui 自带的 LIGHT_GREEN / LIGHT_RED 等常量是给深色背景用的，
/// 在浅色主题下几乎看不清，所以按"深色 / 浅色"两套各取一组对比度足够的颜色。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tone {
    /// 成功、运行中、在线
    Ok,
    /// 错误、失败、危险操作
    Err,
    /// 警告、进行中、未保存
    Warn,
    /// 一般信息（日志 INFO）
    Info,
    /// 次要状态文字（未启动、已停止）
    Muted,
}

impl Tone {
    /// 配色参考 GitHub Primer 的深浅两套色板。
    fn color(self, ui: &egui::Ui) -> Color32 {
        let dark = ui.visuals().dark_mode;
        match (self, dark) {
            (Tone::Ok, false) => Color32::from_rgb(0x1a, 0x7f, 0x37),
            (Tone::Ok, true) => Color32::from_rgb(0x3f, 0xb9, 0x50),
            (Tone::Err, false) => Color32::from_rgb(0xcf, 0x22, 0x2e),
            (Tone::Err, true) => Color32::from_rgb(0xf8, 0x51, 0x49),
            (Tone::Warn, false) => Color32::from_rgb(0x9a, 0x67, 0x00),
            (Tone::Warn, true) => Color32::from_rgb(0xd2, 0x99, 0x22),
            (Tone::Info, false) => Color32::from_rgb(0x09, 0x69, 0xda),
            (Tone::Info, true) => Color32::from_rgb(0x58, 0xa6, 0xff),
            (Tone::Muted, false) => Color32::from_rgb(0x65, 0x6d, 0x76),
            (Tone::Muted, true) => Color32::from_rgb(0x8b, 0x94, 0x9e),
        }
    }

    fn text(self, ui: &egui::Ui, text: impl Into<String>) -> RichText {
        RichText::new(text).color(self.color(ui))
    }
}

fn level_tone(level: Level) -> Tone {
    match level {
        Level::Info => Tone::Info,
        Level::Success => Tone::Ok,
        Level::Error => Tone::Err,
    }
}

/// 页面底色：比分区卡片深一层（浅色主题下是浅灰，深色主题下接近黑），
/// 让卡片和页面之间有一圈看得出的对比。配色参考 GitHub Primer 的 canvas / border。
fn page_fill(dark: bool) -> Color32 {
    if dark {
        Color32::from_rgb(0x0d, 0x11, 0x17)
    } else {
        Color32::from_rgb(0xf6, 0xf8, 0xfa)
    }
}

/// 分区卡片（① 任务列表 / ② 任务配置 / ③ 运行状态）的底色
fn card_fill(dark: bool) -> Color32 {
    if dark {
        Color32::from_rgb(0x1c, 0x21, 0x28)
    } else {
        Color32::from_rgb(0xff, 0xff, 0xff)
    }
}

/// 分区卡片的边框
fn card_stroke(dark: bool) -> egui::Stroke {
    egui::Stroke::new(
        1.0_f32,
        if dark {
            Color32::from_rgb(0x3d, 0x44, 0x4d)
        } else {
            Color32::from_rgb(0xd0, 0xd7, 0xde)
        },
    )
}

/// 强调色：区域序号徽标
fn accent_color(dark: bool) -> Color32 {
    if dark {
        Color32::from_rgb(0x1f, 0x6f, 0xeb)
    } else {
        Color32::from_rgb(0x09, 0x69, 0xda)
    }
}

/// 分区卡片：底色 + 边框 + 圆角。Frame 默认只包住内容，
/// 调用方要在闭包开头调 [`fill_width`] 让卡片占满一行。
fn card(ui: &egui::Ui) -> egui::Frame {
    let dark = ui.visuals().dark_mode;
    egui::Frame::default()
        .fill(card_fill(dark))
        .stroke(card_stroke(dark))
        .corner_radius(8)
        .inner_margin(12)
}

fn fill_width(ui: &mut egui::Ui) {
    ui.set_min_width(ui.available_width());
}

/// 区域标题行里的序号徽标：强调色圆底 + 白色数字。
fn step_badge(ui: &mut egui::Ui, step: u32) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(22.0, 22.0), egui::Sense::hover());
    let radius = rect.height() / 2.0;
    ui.painter()
        .rect_filled(rect, radius, accent_color(ui.visuals().dark_mode));
    ui.painter().text(
        rect.center(),
        egui::Align2::CENTER_CENTER,
        step.to_string(),
        egui::FontId::proportional(14.0),
        Color32::WHITE,
    );
}

/// 分区标题行：左边是「序号徽标 + 标题 + 一句说明」，没有右侧内容。
///
/// 序号对应新用户的操作顺序：① 在列表里新建并选中任务 → ② 配置并启动 → ③ 查看运行状态。
fn section_header(ui: &mut egui::Ui, step: u32, title: &str, desc: &str) {
    section_header_with_right(ui, step, title, desc, |_| {});
}

/// 同 [`section_header`]，右侧多一块内容（状态文字或按钮）由 `right` 填充：
/// 先按自然宽度贴着右边缘排好，左侧的「徽标 + 标题 + 说明」占满剩下的宽度，
/// 各项都以标题行的中线垂直居中。说明放不下时截断，悬停可看全文。
fn section_header_with_right(
    ui: &mut egui::Ui,
    step: u32,
    title: &str,
    desc: &str,
    right: impl FnOnce(&mut egui::Ui),
) {
    // 标题行的高度带：至少放得下 20pt 的标题
    let band = egui::vec2(ui.available_width(), ui.spacing().interact_size.y.max(28.0));
    ui.allocate_ui_with_layout(band, Layout::right_to_left(egui::Align::Center), |ui| {
        // 右到左布局下先放右侧内容，它贴着右边缘；零高度的子区域会被居中放到高度带的中线上
        ui.allocate_ui_with_layout(
            egui::Vec2::ZERO,
            Layout::right_to_left(egui::Align::Center),
            right,
        );
        let left_width = ui.available_width().max(240.0);
        ui.allocate_ui_with_layout(
            egui::vec2(left_width, 0.0),
            Layout::left_to_right(egui::Align::Center),
            |ui| {
                step_badge(ui, step);
                ui.heading(title);
                // 截断标签自带"被截断时悬停显示全文"
                ui.add(egui::Label::new(weak(desc).size(13.5)).truncate());
            },
        );
    });
}

fn validate_connection(conn: &Connection) -> Result<(), String> {
    if conn.name.trim().is_empty() {
        return Err("请填写连接名称".to_owned());
    }
    match conn.kind {
        BrokerKind::Kafka => validate_kafka(&conn.kafka),
        BrokerKind::RabbitMq => rabbitmq::validate_host(&conn.rabbitmq),
    }
}

fn validate_kafka(cfg: &KafkaConfig) -> Result<(), String> {
    if cfg.broker_list().is_empty() {
        return Err("请填写 Kafka 地址，例如 localhost:9092".to_owned());
    }
    if cfg.security_protocol.uses_ssl() && !kafka::SSL_SUPPORTED {
        return Err("当前构建未启用 SSL 支持，请使用 --features kafka-ssl 编译".to_owned());
    }
    if cfg.security_protocol.uses_sasl() {
        match &cfg.sasl {
            None => return Err("选择了 SASL 认证，请填写用户名和密码".to_owned()),
            Some(sasl) if sasl.username.trim().is_empty() => {
                return Err("SASL 用户名不能为空".to_owned())
            }
            _ => {}
        }
    }
    Ok(())
}

/// 任务列表第三列的表头：按任务所属连接的类型显示 Topic / Routing Key。
fn jobs_target_header(cfg: &AppConfig, jobs: &[MockJob]) -> &'static str {
    let mut kafka = false;
    let mut rabbit = false;
    for j in jobs {
        match cfg.connection(&j.connection_id).map(|c| c.kind) {
            Some(BrokerKind::RabbitMq) => rabbit = true,
            _ => kafka = true,
        }
    }
    match (kafka, rabbit) {
        (false, true) => "Routing Key",
        (true, true) => "Topic / Routing Key",
        _ => "Topic",
    }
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
        let mut app = Self::init(cfg_path);
        app.sync_theme(&cc.egui_ctx);
        app
    }

    /// 把配置里的主题偏好应用到 egui（只在变化时调用，避免每帧重复设置）。
    /// 「跟随系统」由 eframe 负责同步操作系统主题，这里不用自己监听。
    fn sync_theme(&mut self, ctx: &egui::Context) {
        if self.theme_applied != Some(self.cfg.ui.theme) {
            let mode = self.cfg.ui.theme;
            ctx.set_theme(match mode {
                ThemeMode::System => egui::ThemePreference::System,
                ThemeMode::Light => egui::ThemePreference::Light,
                ThemeMode::Dark => egui::ThemePreference::Dark,
            });
            self.theme_applied = Some(mode);
        }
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
            // 页面底色比分区卡片深一层，让「任务列表 / 任务配置 / 运行状态」三张卡片从页面上浮出来；
            // 对话框用卡片底色，和分区保持同一种"面板"质感
            let dark = style.visuals.dark_mode;
            style.visuals.panel_fill = page_fill(dark);
            style.visuals.window_fill = card_fill(dark);
            style.visuals.window_stroke = card_stroke(dark);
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
            theme_applied: None,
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

    /// 连接的 MQ 类型；连接已被删除时按 Kafka 显示（此时任务无法运行，文案无关紧要）
    fn connection_kind(&self, conn_id: &str) -> BrokerKind {
        self.cfg
            .connection(conn_id)
            .map(|c| c.kind)
            .unwrap_or(BrokerKind::Kafka)
    }

    fn busy(&self) -> bool {
        self.runtimes.values().any(|r| r.is_running())
            || !self.loading_topics.is_empty()
            || self.conn_dialog.as_ref().map(|d| d.testing).unwrap_or(false)
            || self.toast.is_some()
            || self.screenshot.is_some()
    }

    /// (运行中, 状态文字, 语义色, 已发送, 失败)
    fn job_runtime_summary(&self, id: &str) -> (bool, &'static str, Tone, u64, u64) {
        match self.runtimes.get(id) {
            None => (false, "未启动", Tone::Muted, 0, 0),
            Some(rt) => {
                let s = rt.snapshot();
                if rt.is_running() {
                    if self.pending_restart.contains(id) {
                        (true, "重启中…", Tone::Warn, s.sent, s.failed)
                    } else {
                        (true, "运行中", Tone::Ok, s.sent, s.failed)
                    }
                } else if s.fatal {
                    if s.started_at.is_none() {
                        (false, "启动失败", Tone::Err, s.sent, s.failed)
                    } else {
                        (false, "异常停止", Tone::Err, s.sent, s.failed)
                    }
                } else {
                    (false, "已停止", Tone::Muted, s.sent, s.failed)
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
        let target_label = self.connection_kind(&conn_id).target_label();
        let n = self.cfg.jobs.len() + 1;
        let job = self.cfg.job_template(&conn_id, n);
        self.cfg.add_job(job);
        self.dirty = true;
        self.toast_ok(format!("已创建任务，请填写数据文件与 {target_label} 后启动"));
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
        let probe_conn = conn.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let result = broker::probe(&probe_conn, PROBE_TIMEOUT);
            let _ = tx.send(AsyncResult::ClusterInfo { conn_id, result });
        });
    }

    fn refresh_topics(&mut self, conn_id: &str) {
        if let Some(conn) = self.cfg.connection(conn_id).cloned() {
            self.probe_connection(&conn);
        } else {
            self.toast_error("任务所属的连接不存在，无法刷新列表");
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
        let probe_conn = dlg.draft.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let result = broker::probe(&probe_conn, PROBE_TIMEOUT);
            let _ = tx.send(AsyncResult::TestConnection { token, result });
        });
    }

    fn open_new_connection_dialog(&mut self) {
        let count = self.cfg.connections.len();
        // 类型默认跟随当前选中的连接（没有选中时为 Kafka）；地址沿用选中连接的，方便"再建一个同集群的"
        let kind = self
            .cfg
            .selected_connection()
            .map(|c| c.kind)
            .unwrap_or(BrokerKind::Kafka);
        let brokers = self
            .cfg
            .selected_connection()
            .map(|c| c.kafka.brokers.clone())
            .unwrap_or_else(|| "localhost:9092".to_owned());
        let name = kind.default_connection_name(count);
        self.conn_dialog = Some(ConnDialog {
            draft: Connection {
                id: config::new_id(),
                name: name.clone(),
                kind,
                kafka: KafkaConfig {
                    brokers,
                    ..Default::default()
                },
                rabbitmq: RabbitMqConfig::default(),
            },
            editing: false,
            default_name: name,
            new_index: Some(count),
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
                default_name: String::new(),
                new_index: None,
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
                            self.topics.insert(conn_id.clone(), info.targets);
                            self.health.insert(conn_id, Ok(info.health_label));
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
        self.sync_theme(ctx);
        egui::TopBottomPanel::top("top_bar").show(ctx, |ui| self.ui_top_bar(ui));
        egui::SidePanel::left("side_connections")
            .resizable(true)
            .default_width(300.0)
            .width_range(230.0..=400.0)
            .show(ctx, |ui| self.ui_connection_panel(ui));
        // 下半部分必须先于 CentralPanel 显示：egui 按显示顺序从中央区域里切走底部一块，
        // 之后 CentralPanel 拿到的就是上半部分的剩余区域。
        self.ui_runtime_pane(ctx);
        egui::CentralPanel::default().show(ctx, |ui| self.ui_jobs_pane(ui));
        self.ui_conn_dialog(ctx);
        self.ui_confirm_dialog(ctx);
        self.ui_toast(ctx);
    }

    fn ui_top_bar(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label(RichText::new("MQ Mock Hub").strong().size(20.0));
            ui.label(weak_small(format!("v{} · Kafka · RabbitMQ", env!("CARGO_PKG_VERSION"))));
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
                ui.label(Tone::Warn.text(ui, "有未保存的修改").small());
            } else {
                ui.label(weak_small("配置已保存"));
            }
            ui.with_layout(Layout::right_to_left(egui::Align::Center), |ui| {
                self.ui_theme_combo(ui);
                ui.separator();
                let running = self.running_count();
                if running > 0 {
                    ui.label(Tone::Ok.text(ui, format!("{running} 个任务运行中")));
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

    /// 顶栏右侧的主题下拉：跟随系统 / 浅色 / 深色。选择结果写入配置并标记为未保存。
    fn ui_theme_combo(&mut self, ui: &mut egui::Ui) {
        let before = self.cfg.ui.theme;
        let system_hint = match ui.ctx().system_theme() {
            Some(egui::Theme::Dark) => "跟随操作系统的外观（当前系统为深色）",
            Some(egui::Theme::Light) => "跟随操作系统的外观（当前系统为浅色）",
            None => "跟随操作系统的外观",
        };
        egui::ComboBox::from_id_salt("theme_combo")
            .selected_text(RichText::new(format!("主题：{}", before.label())))
            .show_ui(ui, |ui| {
                ui.set_min_width(110.0);
                for mode in ThemeMode::ALL {
                    let resp = ui.selectable_value(&mut self.cfg.ui.theme, mode, mode.label());
                    if mode == ThemeMode::System {
                        resp.on_hover_text(system_hint);
                    }
                }
            });
        if self.cfg.ui.theme != before {
            self.dirty = true;
            // 立即把新主题应用到 egui（draw 开头也会同步，这里是为了本帧内就生效）
            self.sync_theme(ui.ctx());
            ui.ctx().request_repaint();
        }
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
            ui.label(weak("还没有连接。点击「+ 新建」创建一个 Kafka 或 RabbitMQ 连接。"));
        }

        /// 所选卡片操作行上的小按钮：返回（本帧是否被点击，指针是否停在它上面）
        fn action_button(ui: &mut egui::Ui, text: &str) -> (bool, bool) {
            let r = ui.small_button(text);
            (r.clicked(), r.hovered())
        }

        for conn in &conns {
            let is_sel = Some(&conn.id) == selected.as_ref();
            let (job_count, running) = {
                let jobs = self.cfg.jobs_of(&conn.id);
                (
                    jobs.len(),
                    jobs.iter().filter(|j| self.is_running(&j.id)).count(),
                )
            };
            let health = self.health.get(&conn.id).cloned();
            let refreshing = self.refreshing_topics(&conn.id);
            let refresh_label = match conn.kind {
                BrokerKind::Kafka => "刷新 Topic",
                BrokerKind::RabbitMq => "刷新队列",
            };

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
            let mut over_actions = false;

            // 整张卡片是一个点击区，用来切换选中。卡片的点击区必须登记在卡片内的按钮之前，
            // 按钮才能拿到点击：egui 做命中测试时，同一点击落在多个控件上取最后登记的那个。
            // 所以这里用 scope_builder(UiBuilder::sense(click))——egui 保证该子 Ui 的点击区位于
            // 它所包含的所有控件之下；不能对 Frame::show 的 response 事后调 interact(click)，
            // 那样会登记在按钮之后，卡片会抢走按钮上的点击。
            let card = ui.scope_builder(
                egui::UiBuilder::new()
                    .id_salt(&conn.id)
                    .sense(egui::Sense::click()),
                |ui| {
                    // egui 默认 interaction.selectable_labels = true，可选中的 Label 自己带 click + drag
                    // （用来拖选文字），而且登记在卡片之上——点在卡片文字上时，点击会被文字"吃掉"，
                    // 卡片收不到。卡片作为列表项不需要拖选文字，关掉它，文字就只响应 hover（提示仍可用），
                    // 点击落回整张卡片。
                    ui.style_mut().interaction.selectable_labels = false;
                    egui::Frame::default()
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
                                egui::Label::new(RichText::new(conn.summary()).weak().small().monospace())
                                    .truncate(),
                            )
                            .on_hover_text(conn.summary());
                            ui.horizontal(|ui| {
                                ui.label(weak_small(format!("{} 个任务", job_count)));
                                if running > 0 {
                                    ui.label(Tone::Ok.text(ui, format!("{running} 个运行中")).small());
                                }
                                if refreshing {
                                    ui.spinner();
                                } else {
                                    match &health {
                                        Some(Ok(label)) => ui.label(
                                            Tone::Ok.text(ui, format!("在线 · {label}")).small(),
                                        ),
                                        Some(Err(_)) => ui.label(Tone::Err.text(ui, "无法连接").small()),
                                        None => ui.label(weak_small("未测试")),
                                    };
                                }
                            });

                            // 编辑 / 测试连接 / 刷新 / 删除 跟随所选连接，放在所选卡片内部，
                            // 而不是固定在整个列表的最下方
                            if is_sel {
                                ui.separator();
                                ui.horizontal_wrapped(|ui| {
                                    let (c, h) = action_button(ui, "编辑");
                                    over_actions |= h;
                                    if c {
                                        self.open_edit_connection_dialog();
                                    }
                                    let (c, h) = action_button(ui, "测试连接");
                                    over_actions |= h;
                                    if c {
                                        self.probe_connection(conn);
                                        self.toast_ok("正在测试连接…");
                                    }
                                    let (c, h) = action_button(ui, refresh_label);
                                    over_actions |= h;
                                    if c {
                                        self.refresh_topics(&conn.id);
                                    }
                                    let (c, h) = action_button(ui, "删除");
                                    over_actions |= h;
                                    if c {
                                        self.confirm = Some(Confirm::DeleteConnection(conn.id.clone()));
                                    }
                                });
                            }
                        });
                },
            );
            let resp = card.response.on_hover_cursor(egui::CursorIcon::PointingHand);
            let resp = match &health {
                // 指针停在操作按钮上时不弹连接错误的提示，免得挡住按钮
                Some(Err(e)) if !over_actions => resp.on_hover_text(format!("连接测试失败：{e}")),
                _ => resp,
            };
            if resp.clicked() {
                clicked = Some(conn.id.clone());
            }
            ui.add_space(4.0);
        }
        if let Some(id) = clicked {
            self.select_connection(id);
        }
    }

    /// 上半部分：任务列表 + 任务配置，占中央区域的剩余高度，内容多时可滚动。
    /// 内容的自然高度会记录下来，供自适应分栏使用。
    fn ui_jobs_pane(&mut self, ui: &mut egui::Ui) {
        let out = egui::ScrollArea::vertical()
            .id_salt("main_scroll")
            .auto_shrink([false; 2])
            .show(ui, |ui| {
                ui.add_space(8.0);
                card(ui).show(ui, |ui| {
                    fill_width(ui);
                    self.ui_jobs_section(ui);
                });
                ui.add_space(12.0);
                card(ui).show(ui, |ui| {
                    fill_width(ui);
                    self.ui_job_config_section(ui);
                });
                ui.add_space(12.0);
            });
        let measured = out.content_size.y;
        if measured > 0.0 {
            self.top_content_height = measured;
        }
    }

    /// 自适应模式下上半部分需要的总高度：内容高度 + 滚动区内的上下留白 + 面板内边距。
    fn auto_top_height(&self, total: f32) -> f32 {
        let natural = if self.top_content_height > 0.0 {
            self.top_content_height + 28.0
        } else {
            total * TOP_PANE_RATIO
        };
        natural
            .max(TOP_PANE_MIN_HEIGHT)
            .min((total - BOTTOM_PANE_MIN_AUTO).max(TOP_PANE_MIN_HEIGHT))
    }

    /// 下半部分面板（运行状态 + 日志），与上半部分之间是一条可拖动的分隔条。
    ///
    /// 高度有两种来源：
    /// - 自适应（默认，配置里没有 bottom_pane_height）：上半部分按内容高度分配，剩下的都给这里，
    ///   但不少于 BOTTOM_PANE_MIN_AUTO，任务运行时不用滚动就能看到日志；
    /// - 手动：用户拖过分隔条后高度记进配置，之后每帧按这个高度渲染（窗口太矮时按范围裁剪）。
    ///
    /// egui 的 TopBottomPanel 把高度存在自己的 PanelState 里。这里每帧先把目标高度写进去再 show；
    /// show 之后若实际高度与目标不同，只可能是用户拖动了分隔条，于是记录新高度并标记未保存。
    fn ui_runtime_pane(&mut self, ctx: &egui::Context) {
        let avail = ctx.available_rect();
        let total = avail.height();
        let min_bottom = BOTTOM_PANE_MIN_HEIGHT as f32;
        let max_bottom = (total - TOP_PANE_MIN_HEIGHT).max(min_bottom);
        let target = match self.cfg.ui.bottom_pane_height {
            Some(h) => h as f32,
            // 没有选中任务时这里只有一行提示，不必给日志留空间，收成一条即可
            None if self.cfg.selected_job().is_none() => BOTTOM_PANE_IDLE_HEIGHT,
            None => (total - self.auto_top_height(total)).max(BOTTOM_PANE_MIN_AUTO),
        }
        .clamp(min_bottom, max_bottom);
        ctx.data_mut(|d| {
            d.insert_persisted(
                egui::Id::new(RUNTIME_PANE_ID),
                egui::containers::panel::PanelState {
                    rect: egui::Rect::from_min_max(
                        egui::pos2(avail.left(), avail.bottom() - target),
                        avail.max,
                    ),
                },
            )
        });
        let margin = egui::Margin { left: 8, right: 8, top: 4, bottom: 8 };
        let mut panel_height = 0.0;
        egui::TopBottomPanel::bottom(RUNTIME_PANE_ID)
            .resizable(true)
            .frame(
                egui::Frame::default()
                    .inner_margin(margin)
                    .fill(ctx.style().visuals.panel_fill),
            )
            .height_range(min_bottom..=max_bottom)
            .show(ctx, |ui| {
                // egui 已经按"状态里的高度，或用户拖动分隔条之后的高度"给本面板划好了矩形。
                // 面板高度以这个矩形为准，而不是 Frame 实际占用的高度：内容没撑满时
                // Frame 会比面板矮，拿它比较会把"内容变矮"误判成"用户拖动了分隔条"。
                panel_height = ui.max_rect().height() + margin.sum().y;
                card(ui).show(ui, |ui| {
                    fill_width(ui);
                    self.ui_runtime_section(ui);
                    // 让卡片撑满下半部分：区域边界就是卡片边界，不随内容多少变化
                    let rest = ui.available_height();
                    if rest > 0.0 {
                        ui.allocate_space(egui::vec2(ui.available_width(), rest));
                    }
                });
                // egui 用内容实际占用的矩形（加上边距）画面板背景。卡片已经撑满，
                // 这里只是兜底：万一卡片没占满，也把剩余高度分配掉，背景才不会比分隔条矮一截。
                let rest = ui.available_height();
                if rest > 0.0 {
                    ui.allocate_space(egui::vec2(ui.available_width(), rest));
                }
            });
        let now = panel_height.round();
        if (now - target).abs() > 1.5 {
            let h = (now as u32).clamp(BOTTOM_PANE_MIN_HEIGHT, BOTTOM_PANE_MAX_HEIGHT);
            if self.cfg.ui.bottom_pane_height != Some(h) {
                self.cfg.ui.bottom_pane_height = Some(h);
                self.dirty = true;
            }
        }
    }

    fn ui_jobs_section(&mut self, ui: &mut egui::Ui) {
        let jobs: Vec<MockJob> = self.cfg.jobs.clone();
        let running = self.running_count();
        // 说明告诉新用户：这张卡片是"当前连接下的任务"，点一行即可选中，下方的配置和状态随之切换
        let desc = match self.cfg.selected_connection() {
            Some(c) => format!("当前连接「{}」下的任务，点一行选中它", c.name),
            None => "先在左侧选择或新建一个 MQ 连接，再在这里创建任务".to_owned(),
        };
        section_header_with_right(ui, 1, "Mock 任务", &desc, |ui| {
            ui.label(weak_small(format!(
                "共 {} 个任务，{} 个运行中",
                jobs.len(),
                running
            )));
        });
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
        });

        if jobs.is_empty() {
            ui.label(weak(
                "暂无任务。点击「+ 新建任务」创建，每个任务指定一个数据文件、发送目标（Topic 或 Routing Key）和发送间隔。",
            ));
            return;
        }

        let selected = self.cfg.selected_job_id.clone();
        // 表格直接放在卡片里：卡片本身就有底色和边框，不再套一层分组框
        egui::Grid::new("jobs_grid")
            .num_columns(8)
            .striped(true)
            .spacing([12.0, 6.0])
            .min_col_width(48.0)
            .show(ui, |ui| {
                for h in [
                    "任务",
                    "连接",
                    jobs_target_header(&self.cfg, &jobs),
                    "间隔",
                    "状态",
                    "已发送",
                    "失败",
                    "操作",
                ] {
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
                    let (running, status_text, tone, sent, failed) =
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
                        ui.label(tone.text(ui, status_text));
                    });
                    ui.label(sent.to_string());
                    if failed > 0 {
                        ui.label(Tone::Err.text(ui, failed.to_string()));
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
    }

    fn ui_job_config_section(&mut self, ui: &mut egui::Ui) {
        // 说明里带上所选任务的名字，和上方列表的选中行对应起来
        let desc = match self.cfg.selected_job() {
            Some(j) => {
                let target = self.connection_kind(&j.connection_id).target_label();
                if self.is_running(&j.id) {
                    format!("任务「{}」的文件、{target} 与发送间隔 · 运行中，停止后才能修改", j.name)
                } else {
                    format!("任务「{}」的文件、{target} 与发送间隔", j.name)
                }
            }
            None => "所选任务的文件、Topic 与发送间隔".to_owned(),
        };
        section_header(ui, 2, "任务配置", &desc);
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
        // 文案随所属连接的类型变化：Kafka 填 Topic，RabbitMQ 填 Routing Key（可再选 Exchange）
        let kind = self.connection_kind(&draft.connection_id);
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

                    let (target_hint, pick_empty, pick_some, pick_none) = match kind {
                        BrokerKind::Kafka => (
                            "不存在时由集群自动创建",
                            "已有 Topic",
                            "选择已有 Topic",
                            "暂无 Topic，请先点击刷新",
                        ),
                        BrokerKind::RabbitMq => (
                            "队列名（默认交换机按它投递到同名队列）",
                            "已有队列",
                            "选择已有队列",
                            "暂无队列，请先点击刷新",
                        ),
                    };
                    ui.label(kind.target_label());
                    ui.horizontal(|ui| {
                        ui.add(
                            egui::TextEdit::singleline(&mut draft.topic)
                                .desired_width(220.0)
                                .hint_text(target_hint),
                        );
                        let empty = self
                            .topics
                            .get(&draft.connection_id)
                            .map(|t| t.is_empty())
                            .unwrap_or(true);
                        egui::ComboBox::from_id_salt(("job_topic_pick", &draft.id))
                            .selected_text(RichText::new(if empty { pick_empty } else { pick_some }).small())
                            .show_ui(ui, |ui| {
                                ui.set_min_width(260.0);
                                let targets = self
                                    .topics
                                    .get(&draft.connection_id)
                                    .cloned()
                                    .unwrap_or_default();
                                if targets.is_empty() {
                                    ui.label(weak(pick_none));
                                }
                                for t in targets {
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

                    if kind == BrokerKind::RabbitMq {
                        ui.label("Exchange");
                        ui.horizontal(|ui| {
                            ui.add(
                                egui::TextEdit::singleline(&mut draft.exchange)
                                    .desired_width(220.0)
                                    .hint_text("留空使用默认交换机"),
                            );
                            ui.label(weak_small(
                                "自定义交换机需已绑定队列；留空则按 Routing Key 投递到同名队列",
                            ));
                        });
                        ui.end_row();

                        ui.label("自动声明队列");
                        ui.checkbox(
                            &mut draft.auto_declare,
                            "默认交换机模式下，队列不存在时自动创建（持久化队列）",
                        );
                        ui.end_row();
                    }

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
                    ui.label(weak(match kind {
                        BrokerKind::Kafka => {
                            "数据文件按行依次发送，发到末尾后回到第一行循环；每条报文同步等待 broker 确认后才计时下一条。"
                        }
                        BrokerKind::RabbitMq => {
                            "数据文件按行依次发送，发到末尾后回到第一行循环；每条报文同步等待 RabbitMQ 确认（publisher confirm）后才计时下一条。"
                        }
                    }));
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
                let target_label = job
                    .as_ref()
                    .map(|j| self.connection_kind(&j.connection_id).target_label())
                    .unwrap_or("Topic");
                let ready = job
                    .as_ref()
                    .map(|j| !j.topic.trim().is_empty() && !j.data_file.trim().is_empty())
                    .unwrap_or(false);
                let btn = egui::Button::new(RichText::new("启动任务").strong());
                if ui
                    .add_enabled(ready, btn)
                    .on_disabled_hover_text(format!("请先填写数据文件和 {target_label}"))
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
                Tone::Ok.text(ui, format!("报文预览：{text}{first}")).small().strong()
            }
            Err(e) => Tone::Err.text(ui, format!("报文预览：{e}")).small(),
        };
        // 闭包只借用缓存数据，不再借用 self，避免与界面的可变借用冲突
        egui::CollapsingHeader::new(header)
            .id_salt(("file_preview", path))
            .default_open(false)
            .show(ui, |ui| match &p.result {
                Err(e) => {
                    ui.label(Tone::Err.text(ui, e.as_str()).weak().small());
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
        let job = self.cfg.selected_job().cloned();
        let desc = match &job {
            Some(j) => format!(
                "任务「{}」· {} {} 的发送进度、最近报文与日志",
                j.name,
                self.connection_kind(&j.connection_id).target_label(),
                j.topic
            ),
            None => "所选任务的发送进度、最近报文与日志".to_owned(),
        };
        let manual = self.cfg.ui.bottom_pane_height.is_some();
        section_header_with_right(ui, 3, "运行状态", &desc, |ui| {
            if manual {
                // 手动拖过分隔条后才出现，点击后回到自动高度
                let resp = ui
                    .small_button("恢复自动高度")
                    .on_hover_text("不再使用手动高度：有选中任务时按上方内容高度分配，没有任务时收起");
                if resp.clicked() {
                    self.cfg.ui.bottom_pane_height = None;
                    self.dirty = true;
                }
            } else {
                ui.label(weak_small("拖动本区域上边线可调整高度"));
            }
        });
        let Some(job) = job else {
            ui.add_space(6.0);
            ui.label(weak(if self.cfg.jobs.is_empty() {
                "还没有任务。在上方创建任务并启动后，这里会显示发送进度、最近报文和运行日志。"
            } else {
                "在上方选中一个任务后，这里会显示它的发送进度、最近报文和运行日志。"
            }));
            return;
        };
        let Some(rt) = self.runtimes.get(&job.id) else {
            ui.label(weak(
                "任务尚未启动过。启动后这里会显示发送进度、最近报文和运行日志。",
            ));
            return;
        };
        let s = rt.snapshot();
        let running = rt.is_running();
        let (text, tone) = if running {
            ("运行中", Tone::Ok)
        } else if s.fatal {
            ("异常停止", Tone::Err)
        } else {
            ("已停止", Tone::Muted)
        };
        ui.horizontal_wrapped(|ui| {
            ui.label(tone.text(ui, text).strong().size(16.0));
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
                ui.label(Tone::Err.text(ui, s.failed.to_string()).strong());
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
                ui.label(Tone::Err.text(ui, "最近错误"));
                ui.add(egui::Label::new(Tone::Err.text(ui, e.as_str()).small()).truncate())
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
        // 日志框用页面底色填充，在卡片里像一个内嵌的控制台
        let dark = ui.visuals().dark_mode;
        egui::Frame::group(ui.style()).fill(page_fill(dark)).show(ui, |ui| {
            ui.style_mut().override_font_id = Some(egui::FontId::monospace(12.5));
            // 正好占满下半部分剩余高度，但不小于 96px。不要留空隙：内容比面板矮时
            // 分隔条和面板背景之间会露出一条底色。
            let log_height = ui.available_height().max(96.0);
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
                                        .color(level_tone(line.level).color(ui)),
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
                            .hint_text(format!("例如：{}", dlg.draft.kind.default_connection_name(0))),
                    );
                    ui.end_row();

                    ui.label("MQ 类型");
                    let kind_before = dlg.draft.kind;
                    egui::ComboBox::from_id_salt("conn_kind")
                        .selected_text(dlg.draft.kind.label())
                        .show_ui(ui, |ui| {
                            ui.set_min_width(160.0);
                            for k in BrokerKind::ALL {
                                ui.selectable_value(&mut dlg.draft.kind, *k, k.label());
                            }
                        });
                    if dlg.draft.kind != kind_before {
                        // 名称还是默认值（或留空）时，跟着换成新类型的默认名称；换类型后旧的测试结果不再有意义
                        let name = dlg.draft.name.trim();
                        if let Some(i) = dlg.new_index {
                            if name.is_empty() || name == dlg.default_name {
                                dlg.default_name = dlg.draft.kind.default_connection_name(i);
                                dlg.draft.name = dlg.default_name.clone();
                            }
                        }
                        dlg.test_result = None;
                        dlg.error = None;
                    }
                    ui.label(weak_small("RocketMQ 等后续版本支持"));
                    ui.end_row();

                    match dlg.draft.kind {
                        BrokerKind::Kafka => {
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
                        }

                        BrokerKind::RabbitMq => {
                            ui.label("主机");
                            ui.add(
                                egui::TextEdit::singleline(&mut dlg.draft.rabbitmq.host)
                                    .desired_width(400.0)
                                    .hint_text("例如 localhost 或 10.0.0.1"),
                            );
                            ui.end_row();

                            ui.label("端口");
                            ui.horizontal(|ui| {
                                ui.add(
                                    egui::DragValue::new(&mut dlg.draft.rabbitmq.port)
                                        .range(0..=65535u16)
                                        .speed(1.0),
                                );
                                ui.label(weak_small("0 = 默认端口（5672，启用 TLS 时为 5671）"));
                            });
                            ui.end_row();

                            ui.label("虚拟主机");
                            ui.add(
                                egui::TextEdit::singleline(&mut dlg.draft.rabbitmq.virtual_host)
                                    .desired_width(400.0)
                                    .hint_text("/"),
                            );
                            ui.end_row();

                            ui.label("用户名 / 密码");
                            ui.horizontal(|ui| {
                                ui.add(
                                    egui::TextEdit::singleline(&mut dlg.draft.rabbitmq.username)
                                        .desired_width(190.0),
                                );
                                ui.add(
                                    egui::TextEdit::singleline(&mut dlg.draft.rabbitmq.password)
                                        .password(true)
                                        .desired_width(190.0),
                                );
                            });
                            ui.end_row();

                            ui.label("TLS");
                            ui.checkbox(&mut dlg.draft.rabbitmq.tls, "使用 AMQPS（TLS）加密连接");
                            ui.end_row();

                            ui.label("管理接口地址");
                            ui.add(
                                egui::TextEdit::singleline(&mut dlg.draft.rabbitmq.management_url)
                                    .desired_width(400.0)
                                    .hint_text("http://host:15672，用于刷新队列列表；留空自动推算"),
                            );
                            ui.end_row();
                            ui.label("");
                            ui.label(weak_small("刷新队列依赖 RabbitMQ Management 插件；不可用时仍可发送"));
                            ui.end_row();
                        }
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
                }
            });
            // 测试结果和校验错误各自单独成行并自动换行。对话框按内容自适应大小，
            // 放在 horizontal 里的普通 label 不换行：topic 一多，一整行文字会把窗口撑到
            // 屏幕外，右下角的「保存」按钮就点不到了。
            if !dlg.testing {
                if let Some(r) = &dlg.test_result {
                    let (tone, text) = match r {
                        Ok(m) => (Tone::Ok, m.as_str()),
                        Err(e) => (Tone::Err, e.as_str()),
                    };
                    ui.add(egui::Label::new(tone.text(ui, text)).wrap());
                }
            }
            if let Some(e) = &dlg.error {
                ui.add(egui::Label::new(Tone::Err.text(ui, e.as_str())).wrap());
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
                        .button(Tone::Err.text(ui, "删除").strong())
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
                    ui.label(Tone::text(if is_err { Tone::Err } else { Tone::Ok }, ui, msg));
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

    /// 回归测试：测试连接成功后返回的文字很长（topic 很多）时，对话框不能被撑宽到屏幕外。
    ///
    /// 旧实现把测试结果放在 horizontal 布局里的普通 label 上（不换行），而对话框按内容
    /// 自适应大小，一行几千像素的文字会把窗口撑宽，右下角的「保存」按钮被挤到屏幕外点不到。
    #[test]
    fn long_test_result_does_not_widen_connection_dialog() {
        let cfg_path = empty_config();
        let mut app = App::init(Some(cfg_path.clone()));
        let topics = (1..=8)
            .map(|i| format!("some-very-long-topic-name-number-{i:03}-with-suffix"))
            .collect::<Vec<_>>()
            .join(", ");
        app.conn_dialog.as_mut().unwrap().test_result = Some(Ok(format!(
            "连接成功：1 个 broker（localhost:9092），200 个 topic：{topics} …"
        )));
        let mut harness = harness(app);
        harness.run();

        let screen = harness.ctx.screen_rect();
        let rect = egui::AreaState::load(&harness.ctx, egui::Id::new("conn_dialog"))
            .expect("对话框应仍然打开")
            .rect();
        assert!(
            rect.left() >= screen.left() && rect.right() <= screen.right(),
            "对话框横向超出屏幕（保存按钮会点不到）：对话框 {rect:?}，屏幕 {screen:?}"
        );
        assert!(rect.width() < 650.0, "对话框被测试结果撑宽到 {}px", rect.width());
        assert!(has_label(&harness, "保存"), "保存按钮应仍然可见");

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

    /// 回归测试：所选连接卡片里的「编辑 / 测试连接 / 刷新 / 删除」要跟着选中项走，而且必须点得到。
    ///
    /// 按钮放进卡片后，卡片的点击区必须登记在按钮之前（scope_builder + UiBuilder::sense）；
    /// 否则 egui 做命中测试时同一点击落在多个控件上会取最后登记的那个，卡片会抢走按钮上的点击：
    /// 按钮看着在，点了却只是"选中了这张卡片"。
    #[test]
    fn connection_card_actions_follow_selection_and_are_clickable() {
        let path = two_connection_config();
        let app = App::init(Some(path.clone()));
        let mut harness = harness(app);
        harness.step();

        /// 任务表格的「连接」列会渲染同名文本，这里取最靠左（侧栏）的那个节点的矩形
        fn leftmost(h: &Harness<'_, App>, label: &str) -> egui::Rect {
            h.query_all_by_label(label)
                .min_by(|a, b| a.rect().left().total_cmp(&b.rect().left()))
                .unwrap_or_else(|| panic!("界面上找不到「{label}」"))
                .rect()
        }

        // 初始选中 A：操作行只出现一次，且在 A 的卡片里（A 名称下方、B 卡片之上、与名称左对齐）
        let (name_a, name_b) = (leftmost(&harness, "连接 A"), leftmost(&harness, "连接 B"));
        assert_eq!(
            harness.query_all_by_label("编辑").count(),
            1,
            "操作行只应出现在选中的那张卡片上"
        );
        let edit = harness.get_by_label("编辑").rect();
        assert!(
            edit.top() >= name_a.bottom() && edit.bottom() <= name_b.top(),
            "「编辑」应位于「连接 A」的卡片内：按钮 {edit:?}，A 名称 {name_a:?}，B 名称 {name_b:?}"
        );
        assert!(
            (edit.left() - name_a.left()).abs() < 1.5,
            "操作行应与卡片内的名称左对齐：按钮左边 {}，名称左边 {}",
            edit.left(),
            name_a.left()
        );

        // 点卡片里的「编辑」：打开的是 A 的编辑对话框，点击没有被卡片抢走
        harness.get_by_label("编辑").click();
        harness.step();
        let dlg = harness.state().conn_dialog.as_ref().expect("点「编辑」应打开对话框");
        assert!(dlg.editing, "应是编辑已有连接，而不是新建");
        assert_eq!(dlg.draft.id, "c1");

        // 对话框是屏幕居中锚定的 Window：刚打开的那一帧还不知道自己的尺寸，位置要等下一帧
        // 量出尺寸后才稳定。多跑一帧再取「取消」的位置，否则会点到旧位置上。
        harness.step();
        harness.get_by_label("取消").click();
        harness.step();
        assert!(harness.state().conn_dialog.is_none(), "点「取消」后对话框应关闭");

        // 切到 B：操作行跟着到 B 的卡片里，再点「编辑」打开的就是 B
        let row_b = harness
            .query_all_by_label("连接 B")
            .min_by(|a, b| a.rect().left().total_cmp(&b.rect().left()))
            .unwrap();
        row_b.click();
        harness.step();
        assert_eq!(
            harness.state().cfg.selected_connection_id.as_deref(),
            Some("c2"),
            "点击「连接 B」应切换选中"
        );
        // 切换选中发生在点击那一帧的末尾（两张卡片此时已按旧选中项画完），
        // 再跑一帧，操作行才会出现在 B 的卡片里
        harness.step();
        let name_b = leftmost(&harness, "连接 B");
        let edit = harness.get_by_label("编辑").rect();
        assert_eq!(
            harness.query_all_by_label("编辑").count(),
            1,
            "切换后操作行仍只出现一次"
        );
        assert!(
            edit.top() >= name_b.bottom() && (edit.left() - name_b.left()).abs() < 1.5,
            "切换选中后「编辑」应移到「连接 B」的卡片里：按钮 {edit:?}，B 名称 {name_b:?}"
        );

        harness.get_by_label("编辑").click();
        harness.step();
        let dlg = harness.state().conn_dialog.as_ref().expect("应打开对话框");
        assert_eq!(dlg.draft.id, "c2", "应打开「连接 B」的编辑对话框");

        let _ = std::fs::remove_file(&path);
    }

    /// 两个连接、各一个任务的配置；选中 A / 任务 A。
    fn two_connection_config() -> PathBuf {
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
        path
    }

    fn bottom_pane_height(h: &Harness<'_, App>) -> f32 {
        egui::containers::panel::PanelState::load(&h.ctx, egui::Id::new(RUNTIME_PANE_ID))
            .expect("下半部分面板应该已经渲染过")
            .rect
            .height()
    }

    /// 回归测试：顶栏的主题下拉必须同时改变 egui 的实际主题和配置里的偏好。
    #[test]
    fn theme_combo_switches_theme_and_records_preference() {
        let cfg_path = empty_config();
        let mut app = App::init(Some(cfg_path.clone()));
        app.conn_dialog = None;
        let mut harness = harness(app);
        harness.step();
        assert_eq!(harness.state().cfg.ui.theme, ThemeMode::System);
        assert!(!harness.state().dirty, "初始状态不应有未保存修改");

        // egui 的 ComboBox 按钮在 AccessKit 里没有 label，只有 ComboBox 角色，按角色找它
        fn combo<'a>(h: &'a Harness<'_, App>) -> egui_kittest::Node<'a> {
            h.query_by_role(egui::accesskit::Role::ComboBox)
                .expect("顶栏应有主题下拉框")
        }
        // 跟随系统时 kittest 环境没有系统主题，egui 回退到深色
        for (pick, mode, theme) in [
            ("深色", ThemeMode::Dark, egui::Theme::Dark),
            ("浅色", ThemeMode::Light, egui::Theme::Light),
            ("跟随系统", ThemeMode::System, egui::Theme::Dark),
        ] {
            combo(&harness).click();
            harness.step();
            harness.get_by_label(pick).click();
            harness.run_steps(2);
            assert_eq!(harness.state().cfg.ui.theme, mode, "选择后配置应更新");
            assert_eq!(harness.ctx.theme(), theme, "选择后 egui 主题应立即生效");
            assert!(harness.state().dirty, "切换主题应标记为未保存");
        }

        let _ = std::fs::remove_file(&cfg_path);
    }

    /// 回归测试：拖动上下分栏之间的分隔条，下半部分高度随之变化并被记住；
    /// 点「恢复自动高度」后回到按内容自适应。
    #[test]
    fn dragging_pane_separator_resizes_and_remembers_bottom_pane() {
        let path = two_connection_config();
        let mut app = App::init(Some(path.clone()));
        app.conn_dialog = None;
        let mut harness = harness(app);
        harness.run_steps(4);
        assert_eq!(harness.state().cfg.ui.bottom_pane_height, None, "默认应是自适应高度");
        assert!(!has_label(&harness, "恢复自动高度"), "没拖过分隔条时不应出现恢复按钮");

        let auto_height = bottom_pane_height(&harness);
        let heading_before = harness.query_by_label("运行状态").unwrap().rect();

        // 分隔条在下半部分面板的上边线上；egui 的分隔条只响应 drag、没有 AccessKit 节点，
        // 所以按 PanelState 里的矩形注入指针事件来模拟拖动。
        let state =
            egui::containers::panel::PanelState::load(&harness.ctx, egui::Id::new(RUNTIME_PANE_ID))
            .unwrap();
        let (x, y) = (state.rect.center().x, state.rect.top());
        let pointer = |y: f32, pressed: Option<bool>| match pressed {
            None => egui::Event::PointerMoved(egui::pos2(x, y)),
            Some(p) => egui::Event::PointerButton {
                pos: egui::pos2(x, y),
                button: egui::PointerButton::Primary,
                pressed: p,
                modifiers: egui::Modifiers::NONE,
            },
        };
        harness.input_mut().events.push(pointer(y, None));
        harness.step();
        harness.input_mut().events.push(pointer(y, Some(true)));
        harness.step();
        harness.input_mut().events.push(pointer(y - 120.0, None));
        harness.step();
        harness.input_mut().events.push(pointer(y - 120.0, Some(false)));
        harness.step();
        harness.run_steps(3);

        let dragged = bottom_pane_height(&harness);
        assert!(
            (dragged - (auto_height + 120.0)).abs() < 4.0,
            "向上拖 120px 后下半部分应变高：之前 {auto_height}，现在 {dragged}"
        );
        let saved = harness.state().cfg.ui.bottom_pane_height.expect("拖动后应记住高度");
        assert!((saved as f32 - dragged).abs() < 2.0, "记住的高度应与实际高度一致：{saved} vs {dragged}");
        assert!(harness.state().dirty, "拖动分隔条应标记为未保存");
        let heading_after = harness.query_by_label("运行状态").unwrap().rect();
        assert!(
            heading_after.top() < heading_before.top() - 100.0,
            "「运行状态」标题应随分隔条上移：之前 {:?}，现在 {:?}",
            heading_before,
            heading_after
        );
        assert!(has_label(&harness, "恢复自动高度"), "手动调整后应出现恢复按钮");
        // 再多跑几帧，高度不应漂移
        harness.run_steps(3);
        assert!((bottom_pane_height(&harness) - dragged).abs() < 2.0, "高度在后续帧应保持稳定");

        harness.get_by_label("恢复自动高度").click();
        harness.run_steps(4);
        assert_eq!(harness.state().cfg.ui.bottom_pane_height, None, "点恢复后应回到自适应");
        assert!(
            (bottom_pane_height(&harness) - auto_height).abs() < 4.0,
            "恢复后高度应回到自适应值"
        );
        assert!(!has_label(&harness, "恢复自动高度"));

        let _ = std::fs::remove_file(&path);
    }

    /// 配置文件里保存的分栏高度在启动时直接生效（不依赖用户再拖一次）。
    #[test]
    fn saved_bottom_pane_height_is_applied_on_startup() {
        let path = two_connection_config();
        let mut cfg = AppConfig::load(&path).0;
        cfg.ui.bottom_pane_height = Some(200);
        cfg.save(&path).unwrap();

        let mut app = App::init(Some(path.clone()));
        app.conn_dialog = None;
        let mut harness = harness(app);
        harness.run_steps(4);
        let h = bottom_pane_height(&harness);
        assert!((h - 200.0).abs() < 2.0, "保存的高度 200 应在启动时生效，实际 {h}");
        assert_eq!(harness.state().cfg.ui.bottom_pane_height, Some(200));
        assert!(!harness.state().dirty, "按配置渲染不应产生未保存修改");
        assert!(has_label(&harness, "恢复自动高度"));

        let _ = std::fs::remove_file(&path);
    }

    /// 回归测试：任务有运行记录（出现日志区）后，自动模式不能把"内容没撑满面板"
    /// 误判成"用户拖动了分隔条"。
    ///
    /// 旧实现拿 Frame 实际占用的高度当面板高度，而日志区总比面板矮几像素，于是每帧都
    /// 被记成一次"拖动"：面板每帧缩小几像素直到最小值，并悄悄变成手动模式。
    #[test]
    fn runtime_log_does_not_turn_auto_height_into_manual() {
        let path = two_connection_config();
        let mut app = App::init(Some(path.clone()));
        app.runtimes.insert("j1".into(), JobHandle::failed("无法连接到 Kafka".into()));
        // 和真实程序一样装上中文字体：字号变化后内容高度带小数，最容易暴露这类误差
        let mut harness = harness(app);
        crate::fonts::install_cjk_font(&harness.ctx);
        App::apply_styles(&harness.ctx);

        let mut heights = Vec::new();
        for _ in 0..40 {
            harness.step();
            heights.push(bottom_pane_height(&harness));
        }
        // 布局稳定之后高度不能再变
        let settled = &heights[20..];
        assert!(
            settled.iter().all(|h| (h - settled[0]).abs() < 1.0),
            "自动模式下面板高度应当稳定，实际 {heights:?}"
        );
        assert_eq!(
            harness.state().cfg.ui.bottom_pane_height,
            None,
            "没有用户操作时不应被记成手动高度"
        );
        assert!(!harness.state().dirty, "没有用户操作时不应出现未保存修改");

        let _ = std::fs::remove_file(&path);
    }

    /// 没有选中任务时，自动模式只给下半部分留一条空闲高度；
    /// 拖过分隔条之后同样可以点「恢复自动高度」回到这条高度。
    #[test]
    fn idle_bottom_pane_is_compact_and_restorable() {
        let cfg_path = empty_config();
        let mut app = App::init(Some(cfg_path.clone()));
        app.conn_dialog = None;
        let mut harness = harness(app);
        harness.step();
        let h = bottom_pane_height(&harness);
        assert!(
            (h - BOTTOM_PANE_IDLE_HEIGHT).abs() < 2.0,
            "无任务时下半部分应收成一条，实际 {h}"
        );
        assert!(!has_label(&harness, "恢复自动高度"));

        harness.state_mut().cfg.ui.bottom_pane_height = Some(260);
        harness.step();
        assert!((bottom_pane_height(&harness) - 260.0).abs() < 2.0);
        assert!(has_label(&harness, "恢复自动高度"), "无任务时也要能恢复自动高度");

        harness.get_by_label("恢复自动高度").click();
        harness.run();
        assert_eq!(harness.state().cfg.ui.bottom_pane_height, None);
        assert!((bottom_pane_height(&harness) - BOTTOM_PANE_IDLE_HEIGHT).abs() < 2.0);

        let _ = std::fs::remove_file(&cfg_path);
    }

    /// 三张卡片的标题旁各有一句说明，并且随所选任务变化：
    /// 让新用户看懂「列表里选中的任务」就是「下方配置和运行状态对应的任务」。
    #[test]
    fn section_headers_follow_selected_job() {
        let path = two_connection_config();
        let mut app = App::init(Some(path.clone()));
        app.conn_dialog = None;
        let mut harness = harness(app);
        harness.step();
        assert!(has_label(&harness, "当前连接「连接 A」下的任务，点一行选中它"));
        assert!(has_label(&harness, "任务「任务 A」的文件、Topic 与发送间隔"));
        assert!(has_label(
            &harness,
            "任务「任务 A」· Topic a 的发送进度、最近报文与日志"
        ));

        harness.state_mut().cfg.selected_job_id = Some("j2".into());
        harness.step();
        assert!(has_label(&harness, "任务「任务 B」的文件、Topic 与发送间隔"));
        assert!(has_label(
            &harness,
            "任务「任务 B」· Topic b 的发送进度、最近报文与日志"
        ));

        // 没有选中任务时退回通用说明
        harness.state_mut().cfg.selected_job_id = None;
        harness.step();
        assert!(has_label(&harness, "所选任务的文件、Topic 与发送间隔"));
        assert!(has_label(&harness, "所选任务的发送进度、最近报文与日志"));

        let _ = std::fs::remove_file(&path);
    }

    /// 新建连接对话框里切换 MQ 类型：表单随之切换（Kafka 地址 ↔ RabbitMQ 的主机 / 端口 / vhost…），
    /// 名称还是默认值时跟着换成新类型的默认名。
    #[test]
    fn connection_dialog_switches_between_kafka_and_rabbitmq_forms() {
        let cfg_path = empty_config();
        let app = App::init(Some(cfg_path.clone()));
        let mut harness = harness(app);
        harness.step();
        assert!(has_label(&harness, "Kafka 地址"));
        assert!(!has_label(&harness, "主机"));

        // 顶栏的主题下拉先绘制，对话框里的「MQ 类型」是第二个 ComboBox
        fn kind_combo<'a>(h: &'a Harness<'_, App>) -> egui_kittest::Node<'a> {
            let mut combos = h.query_all_by_role(egui::accesskit::Role::ComboBox);
            let first = combos.next().expect("顶栏应有主题下拉框");
            combos.next().unwrap_or_else(|| panic!("对话框应有 MQ 类型下拉框，只找到 {first:?}"))
        }

        kind_combo(&harness).click();
        harness.step();
        harness.get_by_label("RabbitMQ").click();
        harness.run_steps(2);
        assert!(has_label(&harness, "主机"));
        assert!(has_label(&harness, "虚拟主机"));
        assert!(has_label(&harness, "管理接口地址"));
        assert!(!has_label(&harness, "Kafka 地址"), "切到 RabbitMQ 后不应再显示 Kafka 地址");
        let dlg = harness.state().conn_dialog.as_ref().expect("对话框应仍然打开");
        assert_eq!(dlg.draft.kind, BrokerKind::RabbitMq);
        assert_eq!(dlg.draft.rabbitmq.host, "localhost", "RabbitMQ 表单应有可用的默认值");
        assert_eq!(dlg.draft.name, "本地 RabbitMQ", "名称还是默认值时应跟着换成 RabbitMQ 的默认名");

        kind_combo(&harness).click();
        harness.step();
        harness.get_by_label("Kafka").click();
        harness.run_steps(2);
        assert!(has_label(&harness, "Kafka 地址"));
        assert!(!has_label(&harness, "主机"));
        assert_eq!(harness.state().conn_dialog.as_ref().unwrap().draft.name, "本地 Kafka");

        let _ = std::fs::remove_file(&cfg_path);
    }

    /// RabbitMQ 连接下的任务：三块区域的说明、表头、输入框标签都用 Routing Key 而不是 Topic，
    /// 配置区多出 Exchange 与「自动声明队列」；Kafka 与 RabbitMQ 任务并存时表头两者都显示。
    #[test]
    fn rabbitmq_job_uses_routing_key_labels() {
        let path = std::env::temp_dir().join(format!("mq-mock-hub-test-{}.json", config::new_id()));
        std::fs::write(
            &path,
            r#"{
  "version": 1,
  "connections": [
    {"id": "c1", "name": "本地 RabbitMQ", "kind": "rabbitmq",
     "rabbitmq": {"host": "127.0.0.1", "port": 5672, "virtual_host": "/", "username": "guest", "password": "guest"}},
    {"id": "c2", "name": "连接 B", "kind": "kafka",
     "kafka": {"brokers": "127.0.0.1:2", "security_protocol": "plaintext"}}
  ],
  "jobs": [
    {"id": "j1", "name": "任务 A", "connection_id": "c1", "data_file": "", "topic": "orders", "exchange": "", "auto_declare": true,
     "interval": "1s", "auto_start": false},
    {"id": "j2", "name": "任务 B", "connection_id": "c2", "data_file": "", "topic": "b",
     "interval": "1s", "auto_start": false}
  ],
  "selected_connection_id": "c1",
  "selected_job_id": "j1"
}"#,
        )
        .unwrap();

        let mut app = App::init(Some(path.clone()));
        app.conn_dialog = None;
        let mut harness = harness(app);
        harness.step();

        assert!(has_label(&harness, "127.0.0.1:5672"), "连接列表应显示 RabbitMQ 地址");
        assert!(has_label(&harness, "任务「任务 A」的文件、Routing Key 与发送间隔"));
        assert!(has_label(&harness, "任务「任务 A」· Routing Key orders 的发送进度、最近报文与日志"));
        assert!(has_label(&harness, "Routing Key"), "配置区应以 Routing Key 作为输入框标签");
        assert!(has_label(&harness, "Exchange"));
        assert!(has_label(&harness, "自动声明队列"));
        assert!(has_label(&harness, "刷新队列"), "左侧刷新按钮应拉取队列列表");
        assert!(has_label(&harness, "Topic / Routing Key"), "Kafka 与 RabbitMQ 任务并存时表头应同时显示两者");
        assert!(!has_label(&harness, "刷新 Topic"));
        assert!(!has_label(&harness, "任务「任务 A」的文件、Topic 与发送间隔"));

        // 切到 Kafka 任务后文案回到 Topic，Exchange 行消失
        harness.state_mut().cfg.selected_connection_id = Some("c2".into());
        harness.state_mut().cfg.selected_job_id = Some("j2".into());
        harness.step();
        assert!(has_label(&harness, "任务「任务 B」的文件、Topic 与发送间隔"));
        assert!(!has_label(&harness, "Exchange"));
        assert!(has_label(&harness, "刷新 Topic"));
        assert!(!has_label(&harness, "刷新队列"));

        let _ = std::fs::remove_file(&path);
    }
}
