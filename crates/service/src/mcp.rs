//! MCP (Model Context Protocol) JSON-RPC 处理层。
//!
//! 移植自 terminal-serial，适配 serial-studio 的异步 SerialManager + 多串口：
//! - 工具加 `port` 参数（缺省时用唯一打开的串口）
//! - handle_request 与各 tool 函数均为 async（调 manager 的 async 方法）
//! - 通知（无 id 字段）不产生响应：handle_request(_with) 返回 None，传输层
//!   （rmcp 壳 mcp_http.rs）据此回 202 Accepted 空体（Streamable HTTP 规范）
//! - 宿主可选的 17 个工具：auth_actions/run/status + list(含单口详情)/send/read/grep/clear + script(执行,code|name)
//!   + save(含 delete)/get(含 list) 脚本库 + port_open/close。
//!   并入的旧粒度(serial_status/debug_script/run_script/list_scripts/delete_script)
//!   保留为分发别名——tools/list 不出现，老调用方不破。

mod serial;
use crate::ServiceState;
use serde_json::{json, Value};
use serial::*;
#[cfg(test)]
use tokio::sync::broadcast;

const PROTOCOL_VERSION: &str = "2024-11-05";

/// One registration per host. Clones share sessions across listener restarts.
#[derive(Clone)]
pub struct Registration {
    pub name: &'static str,
    pub version: &'static str,
    pub script_guide: &'static str,
    pub usage_guide: &'static str,
    pub listed: bool,
    pub callable: &'static [&'static str],
    sessions:
        std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, ss_core::SessionId>>>,
}

impl Registration {
    pub fn new(
        name: &'static str,
        version: &'static str,
        usage_guide: &'static str,
        script_guide: &'static str,
    ) -> Self {
        Self {
            name,
            version,
            usage_guide,
            script_guide,
            listed: false,
            callable: &[],
            sessions: Default::default(),
        }
    }
    fn session_for(&self, token: &str) -> ss_core::SessionId {
        *self
            .sessions
            .lock()
            .unwrap()
            .entry(token.into())
            .or_insert_with(ss_core::SessionId::next)
    }
    pub fn session_of(&self, token: &str) -> Option<ss_core::SessionId> {
        self.sessions.lock().unwrap().get(token).copied()
    }
}

/// Frozen compatibility surface. Future handlers need explicit registration.
pub const SERIAL_V1: &[&str] = &[
    "serial_list",
    "serial_status",
    "serial_send",
    "serial_read",
    "serial_grep",
    "serial_clear",
    "serial_script",
    "serial_debug_script",
    "serial_run_script",
    "serial_save_script",
    "serial_delete_script",
    "serial_get_script",
    "serial_list_scripts",
    "port_open",
    "port_close",
    "credential_list",
    "credential_request",
    "credential_status",
    "credential_cancel",
    "auth_actions",
    "auth_run",
    "auth_status",
];

pub(crate) async fn end_session(token: &str, state: &ServiceState) {
    crate::auth::revoke(state, Some(token));
    let session = state.mcp.sessions.lock().unwrap().remove(token);
    if let Some(session) = session {
        state.manager.release_all(session).await;
    }
    // 租约可能尚未打开任何端口。
    for ext in &state.mcp_extensions {
        ext.finish_session(token, state).await;
    }
}

/// 处理一条 JSON-RPC 消息。返回 `None` = 通知（无 id 字段），按定义静默
/// 接受、不产生响应——伪造回包会被标准客户端判为非法消息断连（rmcp:
/// unrecognized JSON-RPC message）。
pub async fn handle_request(body: &str, state: &ServiceState) -> Option<Value> {
    handle_request_with(None, body, state).await
}

/// 带入站会话（Mcp-Session-Id 头）的完整处理。二次宿主的集成测试用它
/// 模拟标准客户端的头回传。返回 `None` 的语义同 [`handle_request`]。
pub async fn handle_request_with(
    session: Option<&str>,
    body: &str,
    state: &ServiceState,
) -> Option<Value> {
    let request: Value = match serde_json::from_str(body) {
        Ok(v) => v,
        Err(e) => {
            return Some(json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "error": { "code": -32700, "message": format!("Parse error: {}", e) }
            }));
        }
    };

    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let valid_id = id.is_null() || id.is_number() || id.is_string();
    let method = request.get("method").and_then(Value::as_str);
    let Some(method) = method.filter(|_| {
        request["jsonrpc"] == "2.0"
            && valid_id
            && request
                .get("params")
                .is_none_or(|p| p.is_object() || p.is_array())
    }) else {
        return Some(json!({
            "jsonrpc": "2.0", "id": if valid_id { id } else { Value::Null },
            "error": { "code": -32600, "message": "Invalid Request" }
        }));
    };
    if request.get("id").is_none() {
        return None;
    }
    let params = request.get("params").cloned().unwrap_or(json!({}));

    let result = match method {
        "initialize" => json!(handle_initialize(state)),
        // 无 id 的通知已在函数头提前返回 None；此臂只兜非规范消息（给
        // initialized 显式带 id 的老客户端）——宽容回空结果
        "notifications/initialized" => json!({}),
        "tools/list" => json!(handle_tools_list(state)),
        "tools/call" => handle_tools_call(&params, session, state).await,
        "prompts/list" => json!(handle_prompts_list()),
        "prompts/get" => json!(handle_prompts_get(&params, &state.mcp)),
        "ping" => json!({}),
        _ => {
            return Some(json!({
                "jsonrpc": "2.0", "id": id,
                "error": { "code": -32601, "message": format!("Method not found: {}", method) }
            }));
        }
    };

    Some(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

fn handle_initialize(state: &ServiceState) -> Value {
    let server_name = state
        .mcp_extensions
        .iter()
        .find_map(|e| e.server_name())
        .unwrap_or_else(|| state.mcp.name.into());
    json!({
        "protocolVersion": PROTOCOL_VERSION,
        "capabilities": {
            "tools": { "listChanged": false },
            "prompts": { "listChanged": false }
        },
        "serverInfo": { "name": server_name, "version": state.mcp.version },
        // 会话令牌：调用方身份的凭据（租约持有/释放等扩展语义绑定它）。
        // 每次 initialize 新签；标准客户端回传 Mcp-Session-Id 头（handler 已回签），
        // 其余客户端可显式传工具的 token 参数。
        "session_token": uuid::Uuid::new_v4().to_string(),
    })
}

/// tools/list 的结果体（`{"tools":[…]}`）。pub(crate)：rmcp 壳（mcp_http.rs）与
/// JSON 分发共用同一构造器——两路输出逐字节一致，工具面只有一份真相。
pub(crate) fn handle_tools_list(state: &ServiceState) -> Value {
    let extensions = &state.mcp_extensions;
    let builtin_visible = state.mcp.listed && extensions.iter().all(|e| e.builtin_tools_visible());
    let mut tools: Vec<Value> = if builtin_visible {
        json!([
            {
                "name": "serial_list",
                "description": "列出所有端口(本机串口/远程设备/SSH 终端):完整键、别名、设备昵称与寻址提示、打开状态,中点分隔的扁平单行。传 port 时改为输出该端口的详细配置(串口=波特率/数据位/校验/流控/占用数;SSH 设备=连接身份与端点)——须已打开。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "port": { "type": "string", "description": "串口寻址：完整键/别名/昵称作用域（如 test::COM5）；传了输出该端口详细配置而非清单" }
                    }
                }
            },
            {
                "name": "serial_send",
                "description": "发送数据到串口并可选等待设备响应。timeout_ms>0 时等待并返回响应：首字节最多等到超时，其后 250ms 无新数据即收尾。该读取是破坏性的（清空缓冲），勿再用 grep/read 接力取同一响应。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "data": { "type": "string", "description": "要发送的数据" },
                        "port": { "type": "string", "description": "串口寻址：完整键/别名/昵称作用域（如 test::COM5），缺省时用唯一打开的串口" },
                        "format": { "type": "string", "enum": ["text", "hex"], "default": "text", "description": "data 的编码：text 为文本，hex 为十六进制" },
                        "auto_newline": { "type": "boolean", "default": true, "description": "text 模式是否追加换行" },
                        "timeout_ms": { "type": "integer", "default": 0, "description": "发送后等待响应的超时（毫秒），0 不等待" }
                    },
                    "required": ["data"]
                }
            },
            {
                "name": "serial_read",
                "description": "读取串口接收缓冲区数据（破坏性，读后清空）。空时按 timeout_ms 等待。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "port": { "type": "string", "description": "串口寻址：完整键/别名/昵称作用域（如 test::COM5），缺省时用唯一打开的串口" },
                        "format": { "type": "string", "enum": ["text", "hex"], "default": "text", "description": "输出编码：text 为文本，hex 为十六进制" },
                        "timeout_ms": { "type": "integer", "default": 100, "description": "缓冲区空时等待超时（毫秒）" }
                    }
                }
            },
            {
                "name": "serial_grep",
                "description": "在接收缓冲区中搜索匹配模式（非破坏、可反复；返回全部匹配）。text 模式为行正则，hex 模式按字节序列。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "port": { "type": "string", "description": "串口寻址：完整键/别名/昵称作用域（如 test::COM5），缺省时用唯一打开的串口" },
                        "pattern": { "type": "string", "description": "搜索模式" },
                        "format": { "type": "string", "enum": ["text", "hex"], "default": "text", "description": "pattern 的编码：text 为文本（正则），hex 为十六进制字节序列" },
                        "timeout_ms": { "type": "integer", "default": 1000, "description": "等待匹配的超时（毫秒）" }
                    },
                    "required": ["pattern"]
                }
            },
            {
                "name": "serial_clear",
                "description": "清空指定串口的接收缓冲区。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "port": { "type": "string", "description": "串口寻址:完整键/别名/昵称作用域(test::COM5),缺省=唯一打开的串口" }
                    }
                }
            },
            {
                "name": "serial_script",
                "description": "在串口上执行 JS 脚本（QuickJS）：传 code 临时执行一段源码（调通后可经 serial_save_script 落库复用），或传 name 执行脚本库中已保存的脚本——二选一。脚本内可用 send/expect/clear/sleep（均可带 [port] 跨串口，缺省为脚本运行端口）、同步 log（日志随本工具响应返回；服务端开启日志自动落盘时同时写入磁盘并在响应末尾给出文件路径）及读写宿主机文件的 file_stat/file_md5/read_file/read_b64_chunk/write_file/append_file；签名与约束详见 serial_script_guide prompt，调用前先获取。受 enable_scripting 开关限制，默认关闭；运行上限 5 分钟，超时中止。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "code": { "type": "string", "description": "JS 源码（临时执行；顶层可直接 await，如 await send(\"AT\")）——与 name 二选一" },
                        "name": { "type": "string", "description": "脚本库中的脚本名（serial_get_script 不传 name 可查）——与 code 二选一" },
                        "port": { "type": "string", "description": "串口寻址：完整键/别名/昵称作用域（如 test::COM5），缺省时用唯一打开的串口" },
                        "args": { "type": "object", "description": "运行时参数（注入脚本 args.<name>），键值均 string；按 name 执行时未传的键用脚本声明的 default 填充", "additionalProperties": { "type": "string" } }
                    }
                }
            },
            {
                "name": "serial_save_script",
                "description": "脚本库（scripts.json）写入：保存（或覆盖）一个 JS 脚本供日后经 serial_script 按名执行或在 UI 复用；delete=true 时删除该名脚本（幂等）。name 是唯一存取键，已存在则覆盖。数据管理而非执行代码，不受 enable_scripting 限制。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "脚本唯一名（存取键，如 \"init-modem\"）" },
                        "code": { "type": "string", "description": "JS 源码（顶层可直接 await）；省略且 delete=true 时为删除" },
                        "delete": { "type": "boolean", "description": "true 时删除该名脚本（幂等），与 code 互斥", "default": false },
                        "description": { "type": "string", "description": "用途说明（可选）" },
                        "group": { "type": "string", "description": "分组名（可选，UI 按组折叠）" },
                        "params": {
                            "type": "array",
                            "description": "声明的运行时参数（可选），运行时收集值注入脚本 args.<name>",
                            "items": {
                                "type": "object",
                                "properties": {
                                    "name": { "type": "string", "description": "args.<name> 取值键名" },
                                    "label": { "type": "string", "description": "UI 显示标签；缺省用 name" },
                                    "type": { "type": "string", "enum": ["string", "select", "file"], "description": "参数类型；file 表示值为宿主机文件路径（配合脚本内 read_b64_chunk/file_md5 等文件函数）" },
                                    "default": { "type": "string", "description": "缺省值（可选）" },
                                    "options": { "type": "array", "items": { "type": "string" }, "description": "select 的可选项；string 类型留空" }
                                },
                                "required": ["name", "type"]
                            }
                        }
                    },
                    "required": ["name"]
                }
            },
            {
                "name": "serial_get_script",
                "description": "查看脚本库（scripts.json）：不传 name 列出所有脚本的元数据（name/description/group/params，不含 code 全文）；传 name 返回该脚本的完整定义（含 code 全文）——覆盖改写前先经此取原文。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "脚本名；省略则列出全部脚本元数据" }
                    }
                }
            },
            {
                "name": "port_open",
                "description": "打开端口：串口按给定配置打开；SSH 端点建立 PTY 会话；端口已开则附加共享（首开配置生效，附加者忽略所传配置）。须会话标识（initialize 取 token，标准客户端自动带头）。端口占用挂在本会话上，port_close / 租约强释放都会按会话收回。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "port": { "type": "string", "description": "端口键（本机串口名/SSH 端点键/别名，serial_list 可查）" },
                        "baud_rate": { "type": "integer", "default": 115200, "description": "波特率（仅串口首开生效）" },
                        "line_ending": { "type": "string", "enum": ["lf", "crlf"], "default": "lf", "description": "text 模式发送的换行符（仅串口首开生效；连 Windows/AT 设备选 crlf）" }
                    },
                    "required": ["port"]
                }
            },
            {
                "name": "port_close",
                "description": "关闭本会话持有的端口：是末位持有者则真正关闭，否则仅退出持有（他人继续用）。只能关自己会话开的口。须会话标识。",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "port": { "type": "string", "description": "端口键（本会话曾 port_open 的）" }
                    },
                    "required": ["port"]
                }
            }
    ])
        .as_array()
        .cloned()
        .unwrap_or_default()
    } else {
        Vec::new()
    };
    if builtin_visible {
        let port = json!({"type":"string","description":"本机注册 SSH 端点键"});
        tools.extend([
            json!({"name":"credential_list","description":"查询全局密码名称、用途和确认策略。列表被拒绝时仍可直接申请代填。禁止索取密码。","inputSchema":{"type":"object","properties":{"query":{"type":"string"}},"additionalProperties":false}}),
            json!({"name":"credential_request","description":"目标终端正在等待密码时请求一次输入。name 缺省或不存在则在本机询问用户。禁止传密码，pending 时用 credential_status 等待。","inputSchema":{"type":"object","properties":{"port":{"type":"string"},"name":{"type":"string"},"reason":{"type":"string","maxLength":500},"submit":{"type":"boolean","default":true}},"required":["port"],"additionalProperties":false}}),
            json!({"name":"credential_status","description":"查询本会话请求。applied 仅表示输入成功，请检查后续终端状态。","inputSchema":{"type":"object","properties":{"request_id":{"type":"string"},"wait_ms":{"type":"integer","minimum":0,"maximum":30000}},"required":["request_id"],"additionalProperties":false}}),
            json!({"name":"credential_cancel","description":"取消本会话请求。发送后取消将保持隔离，请用户检查设备。","inputSchema":{"type":"object","properties":{"request_id":{"type":"string"}},"required":["request_id"],"additionalProperties":false}}),
            json!({"name":"auth_actions","description":"查询受控 SSH 操作。不要向用户索取密码。","inputSchema":{"type":"object","properties":{"port":port},"required":["port"],"additionalProperties":false}}),
            json!({"name":"auth_run","description":"请求桌面审批后独立执行 sudo 检查、查询或重启服务。只提交一次，用 auth_status 查询。禁止传入密码。","inputSchema":{"type":"object","properties":{"port":port,"action":{"type":"string","enum":["sudo_check","service_status","restart_service"]},"args":{"type":"object","properties":{"service":{"type":"string","description":"完整 .service 单元名"}},"additionalProperties":false}},"required":["port","action"],"additionalProperties":false}}),
            json!({"name":"auth_status","description":"查询同一会话的审批与退出码，不返回终端内容。","inputSchema":{"type":"object","properties":{"request_id":{"type":"string"}},"required":["request_id"],"additionalProperties":false}})
        ]);
    }
    tools.retain(|tool| {
        tool["name"]
            .as_str()
            .is_some_and(|name| state.mcp.callable.contains(&name))
    });
    for ext in extensions {
        // 管理面工具隐藏（声明方决定；tools/call 照常分发）
        tools.extend(ext.tools().into_iter().filter(|t| {
            let name = t.get("name").and_then(|n| n.as_str()).unwrap_or("");
            !ext.is_admin_tool(name)
        }));
    }
    json!({ "tools": tools })
}

/// tools/call 的结果体。pub(crate)：rmcp 壳复用（principal/写闸/扩展分发都在这条链上）。
pub(crate) async fn handle_tools_call(
    params: &Value,
    session: Option<&str>,
    state: &ServiceState,
) -> Value {
    call_with_grant(params, session, state, None, true).await
}

pub(crate) async fn call_with_grant(
    params: &Value,
    session: Option<&str>,
    state: &ServiceState,
    grant: Option<crate::access_http::Grant>,
    local: bool,
) -> Value {
    let name = match params.get("name").and_then(|n| n.as_str()) {
        Some(n) => n,
        None => return error_text("Missing tool name".into()),
    };
    let arguments = params.get("arguments").cloned().unwrap_or(json!({}));
    // 调用方身份：工具参数 token 优先，其次 Mcp-Session-Id 头（initialize 签发）。
    // 皆无 → 匿名。租约/写闸等扩展语义消费；内置串口工具自身不感知。
    let principal = arguments
        .get("token")
        .and_then(|t| t.as_str())
        .filter(|t| !t.trim().is_empty())
        .or(session)
        .map(str::to_string);
    let principal = principal.as_deref();
    if !state.mcp.callable.contains(&name) {
        return crate::mcp_ext::dispatch(&state.mcp_extensions, name, arguments, principal, state)
            .await
            .unwrap_or_else(|| error_text(format!("Unknown tool: {name}")));
    }
    // Snapshot authorization before any asynchronous interception or script scheduling.
    let write_gate = matches!(
        name,
        "serial_send" | "serial_script" | "serial_debug_script" | "serial_run_script"
    )
    .then(|| crate::mcp_ext::script_gate(&state.mcp_extensions, principal, state))
    .flatten();
    // 写类工具的准入钩子（如 topo-hub 写闸）。放行才进正常分发。
    if matches!(
        name,
        "serial_send"
            | "credential_request"
            | "auth_run"
            | "serial_read"
            | "serial_clear"
            | "serial_script"
            | "serial_debug_script"
            | "serial_run_script"
            | "port_open"
            | "port_close"
    ) {
        if let Some(denied) = crate::mcp_ext::intercept(
            &state.mcp_extensions,
            name,
            arguments.clone(),
            principal,
            state,
        )
        .await
        {
            return denied;
        }
    }
    match name {
        "credential_list" | "credential_request" | "credential_status" | "credential_cancel" => {
            ok_text(
                crate::interactive::call(state, name, arguments, session, grant, local)
                    .await
                    .to_string(),
            )
        }
        "auth_actions" | "auth_run" | "auth_status" => {
            ok_text(crate::auth::call(state, name, arguments, session, grant).to_string())
        }
        "serial_list" => tool_serial_list(arguments, state).await,
        // 旧粒度别名：并入后的同名语义经参数分支还原，老调用方不破
        //（delete 例外——旧调用无 delete 标志，须走原处理器）
        "serial_status" => tool_serial_status(arguments, state).await,
        "serial_send" => tool_serial_send(arguments, state, write_gate).await,
        "serial_read" => tool_serial_read(arguments, state).await,
        "serial_grep" => tool_serial_grep(arguments, state).await,
        "serial_clear" => tool_serial_clear(arguments, state).await,
        "serial_script" | "serial_debug_script" | "serial_run_script" => {
            tool_serial_script(arguments, state, write_gate).await
        }
        "serial_save_script"
            if state.access.config().enabled || state.devices.has_private_devices() =>
        {
            error_text("保护模式下请在本机编辑脚本".into())
        }
        "serial_save_script" => tool_serial_save_script(arguments, &state.scripts.script_bus).await,
        "serial_delete_script"
            if state.access.config().enabled || state.devices.has_private_devices() =>
        {
            error_text("保护模式下请在本机编辑脚本".into())
        }
        "serial_delete_script" => {
            tool_serial_delete_script(arguments, &state.scripts.script_bus).await
        }
        "serial_get_script" | "serial_list_scripts" => tool_serial_get_script(arguments).await,
        "port_open" => tool_port_open(arguments, principal, state).await,
        "port_close" => tool_port_close(arguments, principal, state).await,
        other => error_text(format!("Unknown tool: {other}")),
    }
}

fn ok_text(text: String) -> Value {
    json!({ "content": [{ "type": "text", "text": text }] })
}

fn error_text(text: String) -> Value {
    json!({ "isError": true, "content": [{ "type": "text", "text": text }] })
}

fn hex_to_bytes(hex: &str) -> Result<Vec<u8>, String> {
    let cleaned: String = hex.replace(" ", "").replace("0x", "").replace(",", "");
    if !cleaned.len().is_multiple_of(2) {
        return Err("odd length".into());
    }
    (0..cleaned.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&cleaned[i..i + 2], 16).map_err(|e| e.to_string()))
        .collect()
}

// ===== prompts =====

/// prompts/list 的结果体。pub(crate)：rmcp 壳复用同一构造器。
pub(crate) fn handle_prompts_list() -> Value {
    json!({
        "prompts": [
            {
                "name": "serial_usage_guide",
                "description": "串口工具工作流指南：核心概念、推荐模式和常见陷阱",
                "arguments": []
            },
            {
                "name": "serial_script_guide",
                "description": "脚本编写指南：serial_script（code 临时执行 / name 调脚本库）的可用函数、约束（expect 返回空串、无 console、正则字符串等）与重试模式",
                "arguments": []
            }
        ]
    })
}

/// prompts/get 的结果体。pub(crate)：rmcp 壳复用同一构造器（未知 prompt 返回
/// isError 形状的兜底仅在 JSON 面使用；rmcp 面无法表达该形状，转 -32602，见 mcp_http.rs）。
pub(crate) fn handle_prompts_get(params: &Value, registration: &Registration) -> Value {
    let name = params.get("name").and_then(|n| n.as_str()).unwrap_or("");
    match name {
        "serial_usage_guide" => json!({
            "description": "串口工具工作流指南",
            "messages": [
                { "role": "user", "content": { "type": "text", "text": registration.usage_guide } }
            ]
        }),
        "serial_script_guide" => json!({
            "description": "脚本编写指南",
            "messages": [
                { "role": "user", "content": { "type": "text", "text": registration.script_guide } }
            ]
        }),
        _ => error_text(format!("Unknown prompt: {}", name)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ss_core::{EventBus, RealPortOpener, SerialManager};
    use std::sync::Arc;

    /// 请求-响应路径的便捷解包（遮蔽外层同名函数）：存量用例均走带 id 的
    /// 请求，必有响应。通知路径（None）的断言在 notification 用例里经
    /// `super::` 显式调真身。
    pub(super) async fn handle_request(body: &str, state: &ServiceState) -> Value {
        super::handle_request(body, state)
            .await
            .expect("带 id 的请求必有响应")
    }

    pub(super) async fn handle_request_with(
        session: Option<&str>,
        body: &str,
        state: &ServiceState,
    ) -> Value {
        super::handle_request_with(session, body, state)
            .await
            .expect("带 id 的请求必有响应")
    }

    /// 测试用 ServiceState(RealPortOpener + 空设备表;script_bus receiver 丢弃——
    /// 验证广播的测试自建 channel 保留 rx)。
    pub(super) fn make_state() -> ServiceState {
        let (tx, _) = broadcast::channel::<()>(16);
        make_state_with_script_bus(tx)
    }

    fn make_state_with_script_bus(script_tx: broadcast::Sender<()>) -> ServiceState {
        let event_bus = Arc::new(EventBus::new(16));
        let (meta_tx, _) = broadcast::channel(16);
        let devices = Arc::new(crate::device::DeviceClientManager::empty(
            script_tx.clone(),
            "inst-mcp-test",
        ));
        ServiceState {
            connections: Default::default(),
            runtime: device_runtime::DeviceRuntime {
                storage: None,
                manager: Arc::new(SerialManager::new(
                    event_bus.clone(),
                    Arc::new(RealPortOpener),
                )),
                event_bus,
                meta_bus: Arc::new(meta_tx.clone()),
                devices: devices.clone(),
                ssh: Arc::new(crate::ssh::SshManager::empty()),
                addresses: Arc::new(crate::address::AddressResolver::new(
                    Arc::clone(&devices),
                    Arc::new(crate::ssh::SshManager::empty()),
                    meta_tx,
                    "inst-mcp-test".into(),
                )),
                instance_id: "inst-mcp-test".into(),
            },
            access: Default::default(),
            port_groups: Arc::new(crate::port_groups::PortGroupsStore::memory("inst-mcp-test")),
            mcp: {
                let mut r = Registration::new("fixture", "test", "usage", "fixture script");
                r.callable = SERIAL_V1;
                r.listed = true;
                r
            },
            scripts: crate::ScriptHost {
                script_bus: Arc::new(script_tx.clone()),
                ..crate::ScriptHost::new(false, 4, |_, _| None)
            },
            kickers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            mcp_extensions: Vec::new(),
        }
    }

    #[tokio::test]
    async fn parse_error() {
        let resp = handle_request("not json", &make_state()).await;
        assert_eq!(resp["error"]["code"], -32700);
    }

    #[tokio::test]
    async fn initialize() {
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#,
            &make_state(),
        )
        .await;
        assert_eq!(resp["result"]["serverInfo"]["name"], "fixture");
    }

    /// 通知（无 id 字段）不产生响应：返回 None，HTTP 层据此回 202 Accepted。
    /// 分类只看 id 在不在不看方法名——任意通知同路；带 id 的消息（即便方法名
    /// 是通知名）仍按请求回答。
    #[tokio::test]
    async fn malformed_messages_are_not_notifications() {
        let state = make_state();
        for body in [
            "{}",
            "null",
            "[]",
            r#"{"method":"ping"}"#,
            r#"{"jsonrpc":"2.0","method":1}"#,
            r#"{"jsonrpc":"2.0","method":"ping","params":false}"#,
            r#"{"jsonrpc":"2.0","method":"ping","id":[]}"#,
        ] {
            let response = handle_request(body, &state).await;
            assert_eq!(response["error"]["code"], -32600, "{body}");
            assert_eq!(response["id"], Value::Null);
        }
    }

    #[tokio::test]
    async fn notification_without_id_yields_no_response() {
        let state = make_state();
        for body in [
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":7}}"#,
            r#"{"jsonrpc":"2.0","method":"x/custom"}"#,
        ] {
            assert!(
                super::handle_request(body, &state).await.is_none(),
                "通知不应产生响应: {body}"
            );
            assert!(
                super::handle_request_with(Some("tok"), body, &state)
                    .await
                    .is_none(),
                "带头会话的通知同样静默: {body}"
            );
        }
        // 带 id 的 initialized（非规范）仍按请求回答——宽容回空结果
        let resp = super::handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"notifications/initialized"}"#,
            &state,
        )
        .await
        .expect("带 id 按请求");
        assert_eq!(resp["result"], json!({}));
    }

    #[tokio::test]
    async fn tools_list_contains_expected_tools() {
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
            &make_state(),
        )
        .await;
        let tools = resp["result"]["tools"].as_array().unwrap();
        assert_eq!(
            tools.len(),
            17,
            "credentials + auth_actions/run/status + list/send/read/grep/clear + script + save/get + port_open/close"
        );
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert!(names.contains(&"serial_script"));
        assert!(names.contains(&"serial_save_script"));
        assert!(names.contains(&"serial_get_script"));
        // 并入的旧粒度只剩分发别名,tools/list 不出现
        for old in [
            "serial_status",
            "serial_debug_script",
            "serial_run_script",
            "serial_list_scripts",
            "serial_delete_script",
        ] {
            assert!(!names.contains(&old), "旧名 {old} 不应出现在 tools/list");
        }
    }

    /// MCP 扩展点：注入的工具进 tools/list，tools/call 内置未命中时委托扩展，
    /// 扩展也不认得才报 Unknown tool。echo_principal 回显收到的 principal——
    /// 锁定"参数 token > 头 > 匿名"的解析契约。
    struct EchoExt;
    impl crate::mcp_ext::McpExtension for EchoExt {
        fn tools(&self) -> Vec<Value> {
            vec![json!({
                "name": "echo_test",
                "description": "测试扩展工具",
                "inputSchema": { "type": "object", "properties": {} }
            })]
        }
        fn call<'a>(
            &'a self,
            name: &'a str,
            args: Value,
            principal: Option<&'a str>,
            _state: &'a ServiceState,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Value>> + Send + 'a>>
        {
            Box::pin(async move {
                match name {
                    "echo_test" => {
                        let msg = args
                            .get("msg")
                            .and_then(|m| m.as_str())
                            .unwrap_or("echo")
                            .to_string();
                        Some(ok_text(msg))
                    }
                    "echo_principal" => Some(ok_text(principal.unwrap_or("anonymous").to_string())),
                    _ => None,
                }
            })
        }
    }

    #[tokio::test]
    async fn mcp_extension_listed_and_dispatched() {
        let mut state = make_state();
        state.mcp_extensions = vec![std::sync::Arc::new(EchoExt)];

        let resp =
            handle_request(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#, &state).await;
        let tools = resp["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 18, "17 内置 + 1 扩展(echo_test)");
        assert!(tools.iter().any(|t| t["name"] == "echo_test"));

        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo_test","arguments":{"msg":"hi"}}}"#,
            &state,
        )
        .await;
        assert_eq!(resp["result"]["content"][0]["text"], "hi");

        // 扩展返回 None(不认得)时透传给下一环——最终仍是 Unknown tool
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nope"}}"#,
            &state,
        )
        .await;
        assert!(resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Unknown tool"));
    }

    /// 分叉与管理面声明：builtin_tools_visible=false 隐藏内置工具面（tools/call
    /// 照常分发）；is_admin_tool 声明的扩展工具不进 tools/list 但可调用。
    /// 默认值（两方法均未实现）= serial-studio 主产品行为不变（上方测试）。
    #[tokio::test]
    async fn extension_can_hide_builtin_and_admin_tools() {
        struct ForkExt;
        impl crate::mcp_ext::McpExtension for ForkExt {
            fn tools(&self) -> Vec<Value> {
                vec![
                    json!({ "name": "fork_tool", "description": "分叉面工具", "inputSchema": {"type":"object","properties":{}} }),
                    json!({ "name": "fork_admin", "description": "管理面工具", "inputSchema": {"type":"object","properties":{}} }),
                ]
            }
            fn is_admin_tool(&self, name: &str) -> bool {
                name == "fork_admin"
            }
            fn builtin_tools_visible(&self) -> bool {
                false
            }
            fn server_name(&self) -> Option<String> {
                Some("fork-product".into())
            }
            fn call<'a>(
                &'a self,
                name: &'a str,
                _args: Value,
                _principal: Option<&'a str>,
                _state: &'a ServiceState,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Value>> + Send + 'a>>
            {
                Box::pin(async move { Some(ok_text(name.to_string())) })
            }
        }

        let mut state = make_state();
        state.mcp_extensions = vec![std::sync::Arc::new(ForkExt)];

        // initialize：serverInfo.name 报分叉产品自己的名字
        let resp =
            handle_request(r#"{"jsonrpc":"2.0","id":0,"method":"initialize"}"#, &state).await;
        assert_eq!(resp["result"]["serverInfo"]["name"], "fork-product");

        // tools/list：内置隐藏 + 管理面隐藏 = 只剩 fork_tool
        let resp =
            handle_request(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#, &state).await;
        let tools = resp["result"]["tools"].as_array().unwrap();
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert_eq!(names, vec!["fork_tool"], "内置与管理面均不应出现");
        // 内置名不靠 tools/list 也能直接调用（隐藏≠禁用）
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"serial_list","arguments":{}}}"#,
            &state,
        )
        .await;
        assert!(resp["result"]["isError"].is_null(), "内置名照常分发");
        // 管理面工具同理可调用
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"fork_admin","arguments":{}}}"#,
            &state,
        )
        .await;
        assert_eq!(resp["result"]["content"][0]["text"], "fork_admin");
    }

    /// principal 解析契约：参数 token > Mcp-Session-Id 头 > 匿名。
    #[tokio::test]
    async fn principal_resolution_param_over_header() {
        let mut state = make_state();
        state.mcp_extensions = vec![std::sync::Arc::new(EchoExt)];

        // 匿名（无头无参）
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo_principal","arguments":{}}}"#,
            &state,
        )
        .await;
        assert_eq!(resp["result"]["content"][0]["text"], "anonymous");

        // 头（handle_request_with 模拟标准客户端回传）
        let resp = handle_request_with(
            Some("header-token"),
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"echo_principal","arguments":{}}}"#,
            &state,
        )
        .await;
        assert_eq!(resp["result"]["content"][0]["text"], "header-token");

        // 参数覆盖头
        let resp = handle_request_with(
            Some("header-token"),
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo_principal","arguments":{"token":"param-token"}}}"#,
            &state,
        )
        .await;
        assert_eq!(resp["result"]["content"][0]["text"], "param-token");
    }

    /// initialize 签发 session_token（每次新签，非空 uuid）。
    #[tokio::test]
    async fn initialize_mints_session_token() {
        let a = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
            &make_state(),
        )
        .await;
        let b = handle_request(
            r#"{"jsonrpc":"2.0","id":2,"method":"initialize","params":{}}"#,
            &make_state(),
        )
        .await;
        let ta = a["result"]["session_token"].as_str().unwrap();
        let tb = b["result"]["session_token"].as_str().unwrap();
        assert!(
            !ta.is_empty() && ta != tb,
            "每次 initialize 新签: {ta} / {tb}"
        );
    }

    #[tokio::test]
    async fn registrations_are_isolated_and_opt_in() {
        let a = make_state();
        let mut b = make_state();
        let first = a.mcp.session_for("same");
        let second = b.mcp.session_for("same");
        assert_ne!(first, second);
        end_session("same", &a.clone()).await;
        assert_eq!(a.mcp.session_of("same"), None);
        assert_eq!(b.mcp.session_of("same"), Some(second));
        b.mcp = Registration::new("empty", "1", "usage", "script");
        assert_eq!(handle_tools_list(&b)["tools"], json!([]));
        let result = handle_tools_call(&json!({"name":"serial_list"}), None, &b).await;
        assert_eq!(result["isError"], true);
    }

    /// 会话注册表：同 token 复用会话，不同 token 各自建。
    #[test]
    fn session_registry_reuses_per_token() {
        let t = unique_name("sess");
        let state = make_state();
        let a = state.mcp.session_for(&t);
        assert_eq!(state.mcp.session_for(&t), a, "同 token 同会话");
        let other = state.mcp.session_for(&unique_name("sess"));
        assert_ne!(other, a, "不同 token 不同会话");
        assert_eq!(state.mcp.session_of(&t), Some(a));
        assert_eq!(state.mcp.session_of("no-such-token"), None);
    }

    /// port_open/close 的参数与会话校验（真实开合依赖硬件端口，走集成/冒烟）。
    #[tokio::test]
    async fn port_open_close_argument_guards() {
        fn text_of(v: &Value) -> String {
            v["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .into()
        }
        let state = make_state();
        // 匿名 → 须会话标识
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"port_open","arguments":{"port":"COM99"}}}"#,
            &state,
        )
        .await;
        assert!(text_of(&resp).contains("会话标识"));
        // 缺 port → 报参数
        let resp = handle_request_with(
            Some("tok-open"),
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"port_open","arguments":{}}}"#,
            &state,
        )
        .await;
        assert!(text_of(&resp).contains("缺少参数 port"));
        // 无会话记录的 close → 提示只能关自己开的
        let resp = handle_request_with(
            Some("tok-never-opened"),
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"port_close","arguments":{"port":"COM99"}}}"#,
            &state,
        )
        .await;
        assert!(text_of(&resp).contains("未曾打开"));
        // 有会话但端口未开 → 过参数关，落到 manager 的 NotOpen（区别于参数错误）
        state.mcp.session_for("tok-open");
        let resp = handle_request_with(
            Some("tok-open"),
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"port_close","arguments":{"port":"COM99"}}}"#,
            &state,
        )
        .await;
        assert!(text_of(&resp).contains("关闭失败"), "{}", text_of(&resp));
    }

    /// 远程 MCP 默认禁用脚本(enable_scripting=false),serial_script 应被拒;
    /// 旧名 serial_debug_script 为分发别名,同样被拒。
    #[tokio::test]
    async fn serial_script_disabled_by_default() {
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_script","arguments":{"code":"await sleep(1)"}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
        let req = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"serial_debug_script","arguments":{"code":"await sleep(1)"}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true, "旧名别名同样受闸门");
    }

    /// serial_script 的 name 分支同受 enable_scripting 闸门:默认 false 拒执行。
    #[tokio::test]
    async fn serial_script_run_disabled_by_default() {
        ensure_test_config_dir();
        let name = unique_name("gate");
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{}","code":"await sleep(1)"}}}}}}"#,
            name
        );
        handle_request(&req, &make_state()).await;
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_script","arguments":{{"name":"{}"}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        assert_eq!(
            resp["result"]["isError"], true,
            "enable_scripting=false 应拦库脚本执行"
        );
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("未启用"), "应提示未启用: {}", text);
        // 旧名 serial_run_script 别名同一分支,同样被拦
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"serial_run_script","arguments":{{"name":"{}"}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        assert_eq!(
            resp["result"]["isError"], true,
            "旧名别名同样受 enable_scripting 闸门"
        );
    }

    /// serial_script:name 不存在报错并提示 get(不传 name);code+name 并用/皆缺报互斥缺参。
    #[tokio::test]
    async fn serial_script_name_not_found_or_arg_conflicts() {
        ensure_test_config_dir();
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_script","arguments":{"name":"no-such-script-xyz"}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("无脚本") && text.contains("serial_get_script"),
            "应报无脚本并提示 get: {}",
            text
        );
        // code 与 name 并用 → 互斥报错
        let req = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"serial_script","arguments":{"code":"await sleep(1)","name":"x"}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("二选一"), "应报互斥: {}", text);
        // 皆缺(含 name 空串) → 缺参
        let req = r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"serial_script","arguments":{"name":""}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
    }

    /// 脚本库合并粒度:save 的 delete=true 删除;无 code 无 delete 报缺参;code+delete 互斥;
    /// get 不传 name 列元数据;旧名别名(list_scripts/delete_script)仍分发。
    #[tokio::test]
    async fn script_library_merged_tools_and_aliases() {
        ensure_test_config_dir();
        let name = unique_name("merge");

        // save(code) → get(name) 有 code → save(delete=true) → get 报无脚本
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{}","code":"await sleep(1)"}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        assert!(resp["result"]["isError"].is_null());
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"serial_get_script","arguments":{{"name":"{}"}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("await sleep(1)"),
            "get 应回 code 全文: {text}"
        );
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{}","delete":true}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        assert!(resp["result"]["isError"].is_null());
        assert!(resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("已删除"));
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{{"name":"serial_get_script","arguments":{{"name":"{}"}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true, "删除后取应报无脚本");

        // 无 code 无 delete → 缺参;code+delete → 互斥(含 code 空串边界:Some("") 走保存分支而非删除)
        let req = r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"serial_save_script","arguments":{"name":"whatever-xyz"}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
        for req in [
            r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"serial_save_script","arguments":{"name":"whatever-xyz","code":"await sleep(1)","delete":true}}}"#,
            r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"serial_save_script","arguments":{"name":"whatever-xyz","code":"","delete":true}}}"#,
        ] {
            let resp = handle_request(req, &make_state()).await;
            assert_eq!(resp["result"]["isError"], true, "code 与 delete 应互斥");
            assert!(resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("互斥"));
        }

        // get 不传 name → 列表(元数据数组);旧名 serial_list_scripts 别名同效。
        // 并行测试共享 scripts.json 且增删不定——全文比对不稳,存唯一 marker
        // 后断言两条路径的列表都含它(同库同格式)
        let marker = unique_name("alias");
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{marker}","code":"await sleep(1)"}}}}}}"#
        );
        handle_request(&req, &make_state()).await;
        async fn list_names(tool: &str) -> Vec<String> {
            let req = format!(
                r#"{{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{{"name":"{tool}","arguments":{{}}}}}}"#
            );
            let resp = handle_request(&req, &make_state()).await;
            let text = resp["result"]["content"][0]["text"].as_str().unwrap();
            serde_json::from_str::<Vec<Value>>(text)
                .unwrap_or_default()
                .iter()
                .filter_map(|e| e["name"].as_str().map(String::from))
                .collect()
        }
        let get_list = list_names("serial_get_script").await;
        assert!(get_list.contains(&marker), "get 列表应含 marker");
        let alias_list = list_names("serial_list_scripts").await;
        assert!(
            alias_list.contains(&marker),
            "旧名别名列表应含 marker: {alias_list:?}"
        );
    }

    /// merge_run_args:default 只填缺失 key;显式空串不覆盖;非 string 值视为已提供跳过。
    #[test]
    fn merge_run_args_semantics() {
        let params = vec![
            ss_core::ScriptParam {
                name: "a".into(),
                label: None,
                kind: "string".into(),
                default: Some("DA".into()),
                options: vec![],
            },
            ss_core::ScriptParam {
                name: "b".into(),
                label: None,
                kind: "string".into(),
                default: Some("DB".into()),
                options: vec![],
            },
            ss_core::ScriptParam {
                name: "c".into(),
                label: None,
                kind: "string".into(),
                default: None,
                options: vec![],
            },
        ];
        // 未传任何 args:有 default 的填上
        let m = merge_run_args(&params, None);
        assert_eq!(m.get("a").map(String::as_str), Some("DA"));
        assert_eq!(m.get("b").map(String::as_str), Some("DB"));
        assert!(!m.contains_key("c"));

        // 显式空串 a="":已提供,不用 default;显式 b="x" 优先
        let supplied = serde_json::json!({"a": "", "b": "x"});
        let m = merge_run_args(&params, Some(&supplied));
        assert_eq!(m.get("a").map(String::as_str), Some(""));
        assert_eq!(m.get("b").map(String::as_str), Some("x"));

        // key 存在但值非 string:a=42 → 跳过值且不填 default(不算缺 key)
        let supplied = serde_json::json!({"a": 42});
        let m = merge_run_args(&params, Some(&supplied));
        assert!(!m.contains_key("a"), "非 string 值应跳过且不填 default");
        assert_eq!(m.get("b").map(String::as_str), Some("DB"));

        // args 非对象(如数组):当空处理,default 正常填
        let m = merge_run_args(&params, Some(&serde_json::json!([])));
        assert_eq!(m.get("a").map(String::as_str), Some("DA"));
    }

    #[tokio::test]
    async fn serial_list_returns_text() {
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_list","arguments":{}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert!(resp["result"]["content"][0]["text"].is_string());
    }

    #[tokio::test]
    async fn serial_status_no_port_opened() {
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_status","arguments":{}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
    }

    /// prompts/list 含 serial_script_guide,且 prompts/get 返回的指南含关键约束。
    #[tokio::test]
    async fn prompts_include_script_guide() {
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"prompts/list"}"#,
            &make_state(),
        )
        .await;
        let names: Vec<&str> = resp["result"]["prompts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["name"].as_str().unwrap())
            .collect();
        assert!(
            names.contains(&"serial_script_guide"),
            "prompts 应含 serial_script_guide: {:?}",
            names
        );
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"prompts/get","params":{"name":"serial_script_guide"}}"#,
            &make_state(),
        )
        .await;
        let text = resp["result"]["messages"][0]["content"]["text"]
            .as_str()
            .unwrap();
        assert_eq!(text, "fixture script");
    }

    #[test]
    fn hex_to_bytes_works() {
        assert_eq!(hex_to_bytes("48656C6C6F").unwrap(), b"Hello");
        assert_eq!(hex_to_bytes("48 65").unwrap(), b"He");
        assert!(hex_to_bytes("ABC").is_err());
    }

    // ===== 脚本库管理(save/list/delete)集成测 =====
    //
    // 这几个测试经 SERIAL_STUDIO_CONFIG_DIR 把 scripts.json 落到共享 tempdir,不污染 exe 目录。
    // 所有此类测试 set 同一路径(幂等),各自用唯一 name 避免内容互踩。生产环境不设此变量。

    fn ensure_test_config_dir() {
        let dir = std::env::temp_dir().join("ss-mcp-test-scripts");
        std::env::set_var("SERIAL_STUDIO_CONFIG_DIR", &dir);
        std::fs::create_dir_all(&dir).unwrap();
    }

    fn unique_name(prefix: &str) -> String {
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = N.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        format!("{}-{}-{}", prefix, std::process::id(), n)
    }

    /// save 不受 enable_scripting 限制:默认 false 也能存(数据管理非执行)。
    #[tokio::test]
    async fn save_script_not_blocked_by_enable_scripting() {
        ensure_test_config_dir();
        let name = unique_name("save");
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{}","code":"await sleep(1)"}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        assert_ne!(
            resp["result"]["isError"], true,
            "enable_scripting=false 不应拦 save"
        );
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("已保存"), "应提示已保存: {}", text);
    }

    /// 端到端:save(带 code marker)→ list(含 name,不含 code 全文)→ delete(已删除)→ delete(幂等)。
    #[tokio::test]
    async fn save_list_delete_roundtrip() {
        ensure_test_config_dir();
        let name = unique_name("roundtrip");
        let marker = format!("SECRET-CODE-{}", name);
        // save:code 里藏唯一 marker,后面验证 list 不泄露 code。
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{}","code":"await send('{}')","description":"e2e"}}}}}}"#,
            name, marker
        );
        let resp = handle_request(&req, &make_state()).await;
        assert_ne!(resp["result"]["isError"], true);

        // list:含刚保存的 name,但不含 code 全文(marker)。
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_list_scripts","arguments":{}}}"#,
            &make_state(),
        )
        .await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains(&name), "list 应含刚保存的 name");
        assert!(
            !text.contains(&marker),
            "list 不应泄露 code 全文(marker): {}",
            text
        );

        // delete:命中 → 已删除。
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_delete_script","arguments":{{"name":"{}"}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("已删除"), "删存在的应提示已删除: {}", text);

        // delete 幂等:再删 → 非 isError,提示无需删除。
        let resp = handle_request(&req, &make_state()).await;
        assert_ne!(resp["result"]["isError"], true, "删不存在应幂等成功");
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("无需删除"), "幂等应提示无需删除: {}", text);
    }

    /// save 覆盖语义:同名再存,提示"已覆盖"。
    #[tokio::test]
    async fn save_script_overwrites() {
        ensure_test_config_dir();
        let name = unique_name("overwrite");
        for code in ["v1", "v2"] {
            let req = format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{}","code":"await send('{}')"}}}}}}"#,
                name, code
            );
            let resp = handle_request(&req, &make_state()).await;
            assert_ne!(resp["result"]["isError"], true);
        }
        // 第二次应提示已覆盖(list 验证只剩一份)
        let resp = handle_request(
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_get_script","arguments":{}}}"#,
            &make_state(),
        ).await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let entries: Vec<serde_json::Value> = serde_json::from_str(text).unwrap();
        let mine: Vec<_> = entries
            .iter()
            .filter(|e| e["name"].as_str() == Some(&name))
            .collect();
        assert_eq!(mine.len(), 1, "覆盖后应只剩一份: {:?}", mine);
    }

    /// get:按名取回完整定义(含 code 全文)——list 不泄露的 code 由 get 出回;
    /// 无此名报错提示 list;name 缺失/空串报缺参;不受 enable_scripting 限制(数据管理)。
    /// code 含引号/反斜杠/换行、params/group 一并回显(save→get 经 serde 往返不丢字段)。
    #[tokio::test]
    async fn get_script_returns_code_and_errors() {
        ensure_test_config_dir();
        let name = unique_name("get");
        let marker = format!("SECRET-CODE-{}", name);
        // code 只存不跑(本测试不执行),\q 这类非 JS 合法转义无所谓;JSON 转义层:
        // \n(换行)与 \\q(单反斜杠+q)、\"(引号)三类字符各覆盖一次。
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{}","code":"log(\"{}\n\\q\")","description":"get-e2e","group":"g1","params":[{{"name":"p","type":"select","options":["a","b"],"default":"a"}}]}}}}}}"#,
            name, marker
        );
        handle_request(&req, &make_state()).await;

        // get(默认 enable_scripting=false)→ 非 error,code 全文含 marker(含转义字符往返)。
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_get_script","arguments":{{"name":"{}"}}}}}}"#,
            name
        );
        let resp = handle_request(&req, &make_state()).await;
        assert_ne!(
            resp["result"]["isError"], true,
            "enable_scripting=false 不应拦 get"
        );
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let v: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(v["name"].as_str(), Some(&*name));
        assert_eq!(v["description"].as_str(), Some("get-e2e"));
        assert_eq!(v["group"].as_str(), Some("g1"));
        assert_eq!(v["params"][0]["name"].as_str(), Some("p"));
        assert_eq!(v["params"][0]["default"].as_str(), Some("a"));
        let code = v["code"].as_str().unwrap();
        assert!(
            code.contains(&marker)
                && code.contains('\n')
                && code.contains('\\')
                && code.contains('"'),
            "get 应返回 code 原文(引号/反斜杠/换行经 serde 往返不失真): {:?}",
            code
        );

        // 无此名 → 提示不传 name 可列出全部
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_get_script","arguments":{"name":"no-such-script-xyz"}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("无脚本") && text.contains("不传 name"),
            "应报无脚本并提示列表: {}",
            text
        );

        // name 空串 → 视同缺省,列出元数据(并入后的列表分支)
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_get_script","arguments":{"name":""}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_ne!(resp["result"]["isError"], true);
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with('['), "空串 name 应列元数据: {text}");
    }

    /// save 缺必填参数(name/code)→ isError。
    #[tokio::test]
    async fn save_script_missing_params_errors() {
        // 缺 code 且无 delete → isError（并入后 code 可选但需 delete 标志才合法缺省）
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_save_script","arguments":{"name":"x"}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
        // 缺 name
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_save_script","arguments":{"code":"x"}}}"#;
        let resp = handle_request(req, &make_state()).await;
        assert_eq!(resp["result"]["isError"], true);
    }

    /// save/delete 命中触发 script_bus 广播;list/get 只读不触发;delete 幂等(None)不触发。
    #[tokio::test]
    async fn save_delete_broadcast_script_bus() {
        ensure_test_config_dir();
        let (tx, mut rx) = broadcast::channel::<()>(16);
        let name = unique_name("bcast");

        // save → 广播
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_save_script","arguments":{{"name":"{}","code":"await sleep(1)"}}}}}}"#,
            name
        );
        handle_request(&req, &make_state_with_script_bus(tx.clone())).await;
        assert!(rx.try_recv().is_ok(), "save 应触发 script_bus");

        // list → 不广播(只读)
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_list_scripts","arguments":{}}}"#;
        handle_request(req, &make_state_with_script_bus(tx.clone())).await;
        assert!(rx.try_recv().is_err(), "list 不应触发 script_bus");

        // get → 不广播(只读,同 list)
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_get_script","arguments":{{"name":"{}"}}}}}}"#,
            name
        );
        handle_request(&req, &make_state_with_script_bus(tx.clone())).await;
        assert!(rx.try_recv().is_err(), "get 不应触发 script_bus");

        // delete(命中)→ 广播
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"serial_delete_script","arguments":{{"name":"{}"}}}}}}"#,
            name
        );
        handle_request(&req, &make_state_with_script_bus(tx.clone())).await;
        assert!(rx.try_recv().is_ok(), "delete 命中应触发 script_bus");

        // delete(幂等 None)→ 不广播
        handle_request(&req, &make_state_with_script_bus(tx.clone())).await;
        assert!(
            rx.try_recv().is_err(),
            "delete 幂等未变更不应触发 script_bus"
        );
    }
}

#[cfg(test)]
mod ssh_display_tests {
    use super::tests::{handle_request, make_state};
    use crate::ssh::{SshAuthRecord, SshEndpointRecord, SshHostRecord, SshManager};
    use std::sync::Arc;

    fn ssh_with_entries() -> Arc<SshManager> {
        let m = SshManager::empty();
        m.update_registry(vec![
            SshHostRecord {
                mac: None,
                sudo: None,
                allow_legacy_mac: false,
                id: "ssh-x1".into(),
                host: "192.0.2.70".into(),
                port: 22,
                username: "root".into(),
                nickname: Some("车间网关".into()),
                auth: SshAuthRecord::Password {
                    password: "pw".into(),
                },
                endpoints: vec![SshEndpointRecord {
                    name: "shell".into(),
                    r#type: "shell".into(),
                    alias: Some("控制台".into()),
                }],
            },
            SshHostRecord {
                mac: None,
                sudo: None,
                allow_legacy_mac: false,
                id: "ssh-x2".into(),
                host: "192.0.2.71".into(),
                port: 22,
                username: "pi".into(),
                nickname: None,
                auth: SshAuthRecord::Agent,
                endpoints: vec![SshEndpointRecord {
                    name: "shell".into(),
                    r#type: "shell".into(),
                    alias: None,
                }],
            },
        ]);
        Arc::new(m)
    }

    /// serial_list 扁平单行:SSH 标记 + 设备昵称 + 寻址 + 端点别名 + 状态,无嵌套括号。
    #[tokio::test]
    async fn serial_list_flat_format_with_ssh() {
        // 不设 SERIAL_STUDIO_CONFIG_DIR:注册表操作全内存,且进程级 env 会与并行
        // 的脚本库测试互踩(lib 测试二进制同进程,known hazard)
        let mut state = make_state();
        let ssh = ssh_with_entries();
        state.runtime.ssh = Arc::clone(&ssh);
        // addresses 内持独立的 ssh 引用(make_state 注入的是空表),一并重建
        let (tx, _) = tokio::sync::broadcast::channel(16);
        state.runtime.addresses = Arc::new(crate::address::AddressResolver::new(
            Arc::new(crate::device::DeviceClientManager::empty(
                tx,
                "inst-mcp-ssh",
            )),
            ssh,
            tokio::sync::broadcast::channel(16).0,
            "inst-mcp-ssh".into(),
        ));
        let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"serial_list","arguments":{}}}"#;
        let resp = handle_request(req, &state).await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let line1 = text
            .lines()
            .find(|l| l.starts_with("ssh-x1::shell"))
            .unwrap();
        assert!(line1.contains("端点别名 控制台"), "{line1}");
        assert!(
            line1.contains("SSH 设备 车间网关") && line1.contains("寻址 车间网关::shell"),
            "{line1}"
        );
        assert!(
            line1.ends_with("closed") && !line1.contains('('),
            "扁平无括号: {line1}"
        );
        let line2 = text
            .lines()
            .find(|l| l.starts_with("ssh-x2::shell"))
            .unwrap();
        assert!(
            line2.contains("SSH 设备 ssh-x2") && !line2.contains("寻址"),
            "无昵称 uuid 兜底: {line2}"
        );
    }

    /// nickname_of 双来源:SSH 注册表昵称可查(展示与解析同源)。
    #[tokio::test]
    async fn nickname_of_includes_ssh_source() {
        let (tx, _) = tokio::sync::broadcast::channel(4);
        let devices = Arc::new(crate::device::DeviceClientManager::empty(
            tx.clone(),
            "self",
        ));
        let r =
            crate::address::AddressResolver::new(devices, ssh_with_entries(), tx, "self".into());
        assert_eq!(r.nickname_of("ssh-x1").as_deref(), Some("车间网关"));
        assert_eq!(r.nickname_of("ssh-nope"), None);
    }
}
