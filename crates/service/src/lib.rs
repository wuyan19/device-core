//! Transport adapters assembled by the host. Hosts select listeners, settings and embedded UI.
pub use ss_device::config;
pub use ss_device::{
    address, device, device_links, discovery, endpoint, port_groups, port_meta_store, protocol,
    remotes_store, ssh,
};
pub use ss_device::{
    bare_name_of, endpoint_kind, instance_no, legacy_origin_view, local_device_view,
    passthrough_port_key, rewrite_remote_device, ssh_device_view, DeviceView, PortView,
    MAX_PASSTHROUGH_SEGMENTS,
};

pub mod access;
mod access_http;
pub mod auth;
pub mod interactive;
pub mod libraries;
pub mod listener;
pub mod log_path;
pub mod macros_store;
pub mod mcp;
pub mod mcp_ext;
/// /mcp 的 rmcp 传输壳（Streamable HTTP）：rmcp 类型 ↔ mcp.rs JSON 面的边界转换。
pub mod mcp_http;
pub mod scripts_store;
mod ws;
pub use access_http::restricted;
use axum::response::IntoResponse;
use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use ss_core::SessionId;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;

/// 应用共享状态：GUI 模式和 headless 模式共用。
/// 运行中脚本的归属:断连/关窗时据此 abort 本连接启动的脚本,防 orphan 占槽(无超时后变无界)。
#[derive(Debug)]
pub enum ScriptOwner {
    /// WS 连接(session 级)。
    Session(SessionId),
    /// Tauri 窗口(label)。
    Window(String),
}

/// 一条运行中脚本:停止信号 + 暂停信号 + 归属 + 种类。
///
/// `paused` 传入 core(set = 脚本线程冻结于字节码边界,clear = 从原处继续);
/// 宏不感知此 flag(Pause/Resume 对宏 run_id 是 no-op,由 `kind` 区分后 warn)。
#[derive(Debug)]
pub struct ScriptRun {
    pub abort: Arc<std::sync::atomic::AtomicBool>,
    pub paused: Arc<std::sync::atomic::AtomicBool>,
    pub owner: ScriptOwner,
    pub kind: ScriptKind,
}

/// 注册表条目种类:Stop 通用;Pause/Resume 仅对 Script 生效(宏无暂停感知)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScriptKind {
    Macro,
    Script,
}

#[derive(Clone)]
pub struct ScriptHost {
    /// 脚本库(scripts.json)变更广播。save/upsert/remove 后通知所有 WS/IPC 客户端
    /// 重新 load_scripts——否则 MCP/Tauri 写入后前端不感知,要重启才看到(内存权威模型)。
    /// 与 meta_bus 同构但隔离:不同数据域,前端各自 reload。
    pub script_bus: Arc<broadcast::Sender<()>>,
    /// 远程脚本执行开关（缓存自 settings.json,WS/MCP 每次检查读内存而非读盘）。
    /// `save_settings`/`apply_settings` 时同步刷新。
    pub enable_scripting: Arc<std::sync::atomic::AtomicBool>,
    /// 脚本并发上限信号量:远程 DoS 防护,限制同时执行的脚本数。
    pub script_semaphore: Arc<tokio::sync::Semaphore>,
    /// 运行中脚本的停止信号:run_id → abort flag。StopScript 时 set flag,脚本 sleep 分段轮询
    /// 命中即抛 JS 异常退出(见 ss_core::script)。脚本结束自动移除。
    pub script_runs: Arc<std::sync::Mutex<HashMap<String, ScriptRun>>>,
    pub log_file: fn(&str, Option<&str>) -> Option<std::path::PathBuf>,
}

impl ScriptHost {
    pub fn new(
        enabled: bool,
        limit: usize,
        log_file: fn(&str, Option<&str>) -> Option<std::path::PathBuf>,
    ) -> Self {
        Self {
            script_bus: Arc::new(broadcast::channel(16).0),
            enable_scripting: Arc::new(enabled.into()),
            script_semaphore: Arc::new(tokio::sync::Semaphore::new(limit)),
            script_runs: Default::default(),
            log_file,
        }
    }
}

#[derive(Clone)]
pub struct ServiceState {
    pub scripts: ScriptHost,
    pub mcp: mcp::Registration,
    /// Tracks transport sessions through final cleanup, across listener restarts.
    pub connections: ss_core::tasks::Tasks,
    pub runtime: DeviceRuntime,
    pub access: Arc<access::AccessControl>,
    pub port_groups: Arc<port_groups::PortGroupsStore>,
    /// WS 连接的踢出通知:session → mpsc sender(载荷 = 端口 canonical 键)。force_close 经此
    /// 点对点下发 Kicked 消息(不靠 EventBus 广播——广播 Lagged 会丢,踢人须必送达)。
    /// 只通知、不断连:断连会触发客户端重连重放把端口抢回,踢人失效;mpsc 让同一连接
    /// 生命周期内可被多次踢(不同端口)。
    pub kickers:
        Arc<std::sync::Mutex<HashMap<SessionId, tokio::sync::mpsc::UnboundedSender<String>>>>,
    /// MCP 工具集扩展(topo-hub 等二次宿主注入;串口工具自身不用)。
    /// 宿主组装时安装，传输层只负责转发。
    pub mcp_extensions: Vec<Arc<dyn mcp_ext::McpExtension>>,
}

/// 将仍使用无参存储函数的请求固定在所属实例。独立 spawn 的任务须再次绑定。
pub async fn in_storage<F: std::future::Future>(
    storage: Option<config::Storage>,
    task: F,
) -> F::Output {
    match storage {
        Some(root) => root.scope(task).await,
        None => task.await,
    }
}

pub async fn storage_layer(
    axum::extract::State(storage): axum::extract::State<Option<config::Storage>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    in_storage(storage, next.run(request)).await
}

pub use device_runtime::{validate_alias, DeviceRuntime};
impl std::ops::Deref for ServiceState {
    type Target = DeviceRuntime;
    fn deref(&self) -> &DeviceRuntime {
        &self.runtime
    }
}
pub async fn list_ports_with_meta(state: &ServiceState) -> Vec<PortView> {
    device_runtime::list_ports_with_meta(state).await
}

/// 强制关闭端口：踢掉 keep(本地会话集)之外的持有者，并经 kickers 点对点向每个被踢
/// 会话下发 Kicked 通知（canonical 端口键）。顺序必须先移除持有者、后发通知——先发
/// 通知的话被踢方可在清理前继续读写。只通知不断连：断连会触发客户端重连重放把端口
/// 抢回，踢人失效。Tauri 命令与测试共用此入口，杜绝两处逻辑漂移。
pub async fn force_close(
    state: &ServiceState,
    port: &str,
    keep: &std::collections::HashSet<ss_core::SessionId>,
) -> Result<Vec<ss_core::SessionId>, ss_core::SerialError> {
    let kicked = state.runtime.force_close_others(port, keep).await?;
    if !kicked.is_empty() {
        let key = state.manager.canon_key(port);
        let kickers = state.kickers.lock().unwrap();
        for session in &kicked {
            if let Some(tx) = kickers.get(session) {
                let _ = tx.send(key.clone());
            }
        }
    }
    Ok(kicked)
}

pub fn set_alias_and_notify(
    state: &ServiceState,
    port: &str,
    alias: Option<String>,
) -> Result<(), String> {
    device_runtime::set_alias_and_notify(state, port, alias)
}

/// 基础路由（/ws、/api/ports、/mcp），无 fallback。二次宿主（topo-hub）以
/// base_router 起拼，追加自己的路由并替换 SPA fallback；本仓两个宿主
/// （Tauri GUI、headless bin）仍走 create_router。
/// /mcp 是 rmcp 的 tower 服务（route_service 嵌入，全方法交给 rmcp 分流），
/// 外面套 access 守卫中间件（route_layer 只作用于先前已注册的路由）。
pub fn base_router(state: ServiceState) -> Router {
    let mcp = mcp_http::streamable_http(state.clone());
    Router::new()
        .route_service("/mcp", mcp)
        // 守卫只作用于 /mcp（route_layer 只盖先前注册的路由）；from_fn_with_state
        // 供守卫里的 State 提取器（from_fn 的中间件自身 state 恒为 ()）
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            access_http::mcp_guard,
        ))
        .route("/ws", get(ws::ws_handler))
        .route("/api/ports", get(list_ports))
        .route("/api/access/status", get(access_http::status))
        .route("/api/access/verify", post(access_http::verify))
        .route("/api/access/logout", post(access_http::logout))
        .layer(axum::middleware::from_fn_with_state(
            state.storage.clone(),
            storage_layer,
        ))
        .with_state(state)
}

/// 二次宿主的 TLS 安全路由适配：给任意组合路由打 SecureTransport 标记
/// （与内置 create_secure_router 同构——访问验证按「请求来自 TLS 监听」放行
/// 敏感操作）。注入 supervisor router_factory 的宿主给 secure 侧套本层。
pub fn mark_secure(router: Router) -> Router {
    router.layer(axum::Extension(access_http::SecureTransport))
}

/// REST: 列出端口（带别名）。WS 客户端也可通过 `{"action":"list"}` 获取。
async fn list_ports(
    State(state): State<ServiceState>,
    secure: Option<axum::Extension<access_http::SecureTransport>>,
    headers: axum::http::HeaderMap,
) -> impl IntoResponse {
    let grant = access_http::Grant::new(&state, secure.is_some(), &headers);
    (
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(access_http::visible_ports(&state, &grant, false).await),
    )
}
