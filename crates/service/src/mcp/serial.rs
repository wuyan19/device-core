//! Explicitly installed serial compatibility handlers.
use super::{error_text, hex_to_bytes, ok_text};
use crate::{address::AliasMatch, ServiceState};
use serde_json::{json, Value};
use tokio::sync::broadcast;
/// 解析 port 参数为规范键。缺省时用唯一打开的串口。
///
/// 解析交给 manager 边界的 canon_key(别名单点定义):裸名/端口别名/设备昵称作用域
/// (`test::COM5`)统一解析。canon 对"多命中歧义"只能 warn+透传(热路径无错误通道),
/// 这里用同一 AddressResolver 索引把候选讲清楚——单一真相,呈现分化。
async fn resolve_port(args: &Value, state: &ServiceState) -> Result<String, String> {
    let manager = &state.manager;
    if let Some(p) = args.get("port").and_then(|v| v.as_str()) {
        let key = manager.canon_key(p);
        if crate::access_http::restricted(state, &key) {
            return Err("此连接不允许通过 MCP 访问".into());
        }
        // 输入是裸名且未被解析改写 → 查索引区分"无此别名"与"歧义"
        let norm = ss_core::normalize_port_key(p);
        if norm == key && !norm.contains(ss_core::PORT_KEY_SEP) {
            if let AliasMatch::Ambiguous(cands) = state.addresses.lookup_port(&norm) {
                return Err(format!(
                    "端口别名「{}」匹配多个端口 {:?},请使用完整键或设备昵称作用域(如 设备昵称::端口)",
                    norm, cands.into_iter().filter(|key| !crate::access_http::restricted(state, key)).collect::<Vec<_>>()
                ));
            }
        }
        return Ok(key);
    }
    let open: Vec<_> = manager
        .list_open_ports()
        .await
        .into_iter()
        .filter(|key| !crate::access_http::restricted(state, key))
        .collect();
    match open.len() {
        1 => Ok(open[0].clone()),
        0 => Err("未打开任何串口，请先在 UI 打开或通过 WS 的 open 命令".into()),
        _ => Err(format!("打开了多个串口 {:?}，必须指定 port 参数", open)),
    }
}

/// port_open：打开端口（占用挂 token 对应的 MCP 会话上）。已开则附加共享。
pub(super) async fn tool_port_open(
    args: Value,
    principal: Option<&str>,
    state: &ServiceState,
) -> Value {
    let Some(port) = args.get("port").and_then(|v| v.as_str()) else {
        return error_text("缺少参数 port（要打开的端口键，serial_list 可查）".into());
    };
    let Some(token) = principal else {
        return error_text(
            "打开端口须会话标识：initialize 取 token（标准客户端自动带头），或在工具参数传 token"
                .into(),
        );
    };
    let canonical = state.manager.canon_key(port);
    if crate::access_http::restricted(state, &canonical) {
        return error_text("此连接不允许通过 MCP 访问".into());
    }
    let line_ending = match args.get("line_ending").and_then(|v| v.as_str()) {
        Some("crlf") => ss_core::LineEnding::CRLF,
        Some("lf") | None => ss_core::LineEnding::LF,
        Some(other) => return error_text(format!("line_ending 仅支持 lf/crlf: {other}")),
    };
    let config = ss_core::SerialConfig {
        baud_rate: args
            .get("baud_rate")
            .and_then(|b| b.as_u64())
            .unwrap_or(115_200) as u32,
        line_ending,
        ..ss_core::SerialConfig::default()
    };
    let result = if let Some(open) = state
        .mcp_extensions
        .iter()
        .find_map(|ext| ext.open_port(token, &canonical, config.clone(), state))
    {
        open.await
    } else {
        state
            .manager
            .acquire_canonical(canonical.clone(), config, state.mcp.session_for(token))
            .await
            .map_err(|e| e.to_string())
    };
    match result {
        Ok(ss_core::AcquireResult::Opened {
            config,
            holders,
            resolved,
        }) => ok_text(format!(
            "已打开 {resolved}（{} 波特，{} 人持有，首开配置已生效）",
            config.baud_rate, holders
        )),
        Ok(ss_core::AcquireResult::Attached {
            config,
            holders,
            resolved,
        }) => ok_text(format!(
            "已附加 {resolved}（端口已开，{} 人持有，现行配置 {} 波特——附加不改配置）",
            holders, config.baud_rate
        )),
        Err(e) => error_text(format!("打开失败: {e}")),
    }
}

/// port_close：仅释放本会话的持有（末位才真正关闭）。
pub(super) async fn tool_port_close(
    args: Value,
    principal: Option<&str>,
    state: &ServiceState,
) -> Value {
    let Some(port) = args.get("port").and_then(|v| v.as_str()) else {
        return error_text("缺少参数 port".into());
    };
    let Some(token) = principal else {
        return error_text("关闭端口须会话标识（token 参数或 Mcp-Session-Id 头）".into());
    };
    let canonical = state.manager.canon_key(port);
    if let Some(close) = state
        .mcp_extensions
        .iter()
        .find_map(|ext| ext.close_port(token, &canonical, state))
    {
        return match close.await {
            Ok(true) => ok_text(format!("已退出持有 {port}")),
            Ok(false) => error_text(format!("本会话未持有 {port}")),
            Err(e) => error_text(e),
        };
    }
    let Some(session) = state.mcp.session_of(token) else {
        return error_text("本会话未曾打开过端口（只能关自己开的口）".into());
    };
    match state.manager.release(port, session).await {
        Ok(ss_core::ReleaseOutcome::Closed) => {
            ok_text(format!("已关闭 {port}（本会话是末位持有者）"))
        }
        Ok(ss_core::ReleaseOutcome::Released { remaining }) => ok_text(format!(
            "已退出持有 {port}（还有 {remaining} 人，端口保持打开）"
        )),
        Ok(ss_core::ReleaseOutcome::NotHeld) => {
            error_text(format!("本会话未持有 {port}（端口未开或不是你开的）"))
        }
        Err(e) => error_text(format!("关闭失败: {e}")),
    }
}

pub(super) async fn tool_serial_list(args: Value, state: &ServiceState) -> Value {
    // 传 port → 该端口详细配置（原 serial_status 并入）；不传列全部端口
    if args.get("port").and_then(|v| v.as_str()).is_some() {
        return tool_serial_status(args, state).await;
    }
    // 合并视图(本地 + 远端设备桶 + 别名 + 本地占有权覆盖)——与 UI/REST/WS 同一数据源,
    // 远程设备的端口对 MCP 可见且带远端别名(下沉后 MCP 免费获得远程能力的落点)
    let mut views = crate::list_ports_with_meta(state).await;
    views.retain(|v| !crate::access_http::restricted(state, &v.info.name));
    if views.is_empty() {
        return ok_text("未发现任何串口".into());
    }
    let mut out = Vec::with_capacity(views.len());
    for v in views {
        // 扁平单行:键 · 别名 · [SSH ]设备 昵称 · 寻址 提示 · 状态 [· N 人]。
        // 消费者是 agent——中点分隔的一层结构最易解析(此前三层嵌套括号)。
        // 键保留完整复合键:open 需要机器可用的精确名。
        let mut parts = vec![v.info.name.clone()];
        let dev_id = ss_core::split_port_key(&v.info.name).0;
        let is_ssh = dev_id != ss_core::LOCAL_DEVICE_ID && state.ssh.has_host(dev_id);
        if let Some(a) = &v.alias {
            // SSH 行标"端点别名"——与设备昵称说破两个身份(裸名=端点别名,前缀=设备昵称)
            let label = if is_ssh { "端点别名" } else { "别名" };
            parts.push(format!("{label} {a}"));
        }
        if dev_id != ss_core::LOCAL_DEVICE_ID {
            // 提示用裸后缀(目标机上的端口名),拼出的 昵称::<后缀> 才是可解析寻址;
            // SSH 标记让 agent 一眼区分终端会话与串口(交互方式不同)
            let suffix = ss_core::split_port_key(&v.info.name).1;
            let kind = if is_ssh { "SSH 设备" } else { "设备" };
            match state.addresses.nickname_of(dev_id) {
                Some(nick) => {
                    parts.push(format!("{kind} {nick}"));
                    parts.push(format!("寻址 {nick}::{suffix}"));
                }
                None => parts.push(format!("{kind} {dev_id}")),
            }
        }
        if v.info.opened {
            parts.push("open".into());
            if v.info.holders > 0 {
                parts.push(format!("{} 人", v.info.holders));
            }
        } else {
            parts.push("closed".into());
        }
        out.push(parts.join(" · "));
    }
    ok_text(out.join("\n"))
}

pub(super) async fn tool_serial_send(
    args: Value,
    state: &ServiceState,
    write_gate: Option<ss_core::WriteGateFn>,
) -> Value {
    let manager = &state.manager;
    let port = match resolve_port(&args, state).await {
        Ok(p) => p,
        Err(e) => return error_text(e),
    };
    let data_str = match args.get("data").and_then(|d| d.as_str()) {
        Some(d) => d,
        None => return error_text("Missing required parameter: data".into()),
    };
    let format = args
        .get("format")
        .and_then(|f| f.as_str())
        .unwrap_or("text");
    let auto_newline = args
        .get("auto_newline")
        .and_then(|a| a.as_bool())
        .unwrap_or(true);

    // 换行由端口 line_ending 决定（open 时配），这里只声明是否追加
    match manager
        .send_guarded_canonical(&port, data_str, format, auto_newline, write_gate)
        .await
    {
        Ok(0) => error_text("No data to send".into()),
        Ok(n) => {
            let timeout_ms = args.get("timeout_ms").and_then(|t| t.as_u64()).unwrap_or(0);
            if timeout_ms > 0 {
                // 带静默期读取：首字节等到 timeout_ms，之后连续无新数据即视为响应完整，
                // 避免 drain() 取首片即返回导致多分片响应被截断。
                // 静默期 250ms：交互式 CLI「立即回显→执行停顿→输出」两段式间隔常大于
                // 40ms；代价是每次调用尾延约 +210ms,换完整响应值得
                let resp = manager
                    .drain_buffer_quiet_canonical(&port, timeout_ms, 250)
                    .await
                    .unwrap_or_default();
                if resp.is_empty() {
                    ok_text(format!("Sent {} bytes, no response", n))
                } else {
                    ok_text(String::from_utf8_lossy(&resp).into_owned())
                }
            } else {
                ok_text(format!("Sent {} bytes", n))
            }
        }
        Err(e) => error_text(format!("Send failed: {}", e)),
    }
}

pub(super) async fn tool_serial_read(args: Value, state: &ServiceState) -> Value {
    let manager = &state.manager;
    let port = match resolve_port(&args, state).await {
        Ok(p) => p,
        Err(e) => return error_text(e),
    };
    let timeout_ms = args
        .get("timeout_ms")
        .and_then(|t| t.as_u64())
        .unwrap_or(100);
    let format = args
        .get("format")
        .and_then(|f| f.as_str())
        .unwrap_or("text");

    let data = match manager.drain_buffer_canonical(&port, timeout_ms).await {
        Ok(d) => d,
        Err(e) => return error_text(e.to_string()),
    };
    let output = match format {
        "hex" => data
            .iter()
            .map(|b| format!("{:02X}", b))
            .collect::<Vec<_>>()
            .join(""),
        _ => String::from_utf8_lossy(&data).to_string(),
    };
    ok_text(output)
}

pub(super) async fn tool_serial_status(args: Value, state: &ServiceState) -> Value {
    let manager = &state.manager;
    let port = match resolve_port(&args, state).await {
        Ok(p) => p,
        Err(e) => return error_text(e),
    };
    match manager.status_canonical(&port).await {
        Some(cfg) => {
            let holders = manager.holder_count_canonical(&port).await.unwrap_or(0);
            // 别名从合并视图取(本地 ports.json + 远端缓存透传),远端口的别名也能展示
            let alias = crate::list_ports_with_meta(state)
                .await
                .into_iter()
                .find(|v| v.info.name == port)
                .and_then(|v| v.alias);
            let alias_line = match alias {
                Some(a) => format!("Alias: {}\n", a),
                None => String::new(),
            };
            // SSH 端点:串口参数无意义,显示连接身份(设备/认证/端点)——与通道条同语义
            let (dev, _rest) = ss_core::split_port_key(&port);
            let body = if dev != ss_core::LOCAL_DEVICE_ID && state.ssh.has_host(dev) {
                let rec = state
                    .ssh
                    .registry_snapshot()
                    .into_iter()
                    .find(|r| r.id == dev);
                match rec {
                    Some(r) => format!(
                        "SSH device: {} ({}@{}:{})\nAuth: {}\nEndpoint: {}\nHolders: {}",
                        r.label(),
                        r.username,
                        r.host,
                        r.port,
                        crate::ssh::auth_label_of(&r.auth),
                        _rest,
                        holders
                    ),
                    None => format!("Holders: {}", holders),
                }
            } else {
                format!(
                    "Baud rate: {}\nData bits: {:?}\nParity: {:?}\nStop bits: {:?}\nFlow control: {:?}\nLine ending: {:?}\nHolders: {}",
                    cfg.baud_rate, cfg.data_bits, cfg.parity, cfg.stop_bits, cfg.flow_control, cfg.line_ending, holders
                )
            };
            ok_text(format!("Port: {}\n{alias_line}{body}", port))
        }
        None => error_text(format!("Port {} not open", port)),
    }
}

pub(super) async fn tool_serial_grep(args: Value, state: &ServiceState) -> Value {
    let manager = &state.manager;
    let port = match resolve_port(&args, state).await {
        Ok(p) => p,
        Err(e) => return error_text(e),
    };
    let pattern = match args.get("pattern").and_then(|p| p.as_str()) {
        Some(p) => p,
        None => return error_text("Missing required parameter: pattern".into()),
    };
    let timeout_ms = args
        .get("timeout_ms")
        .and_then(|t| t.as_u64())
        .unwrap_or(1000);
    let format = args
        .get("format")
        .and_then(|f| f.as_str())
        .unwrap_or("text");

    if format == "hex" {
        let pat = match hex_to_bytes(pattern) {
            Ok(b) => b,
            Err(e) => return error_text(format!("Invalid hex pattern: {}", e)),
        };
        if pat.is_empty() {
            return error_text("Pattern is empty".into());
        }
        let matches = match manager
            .grep_buffer_bytes_canonical(&port, pat, timeout_ms)
            .await
        {
            Ok(m) => m,
            Err(e) => return error_text(e.to_string()),
        };
        if matches.is_empty() {
            return ok_text("No match found (timeout)".into());
        }
        let out: Vec<String> = matches
            .iter()
            .map(|(pos, ctx)| {
                let hex: String = ctx
                    .iter()
                    .map(|b| format!("{:02X}", b))
                    .collect::<Vec<_>>()
                    .join(" ");
                format!("offset {}: {}", pos, hex)
            })
            .collect();
        ok_text(out.join("\n"))
    } else {
        match manager
            .grep_buffer_canonical(&port, pattern, timeout_ms)
            .await
        {
            Ok(lines) => {
                if lines.is_empty() {
                    ok_text("No match found (timeout)".into())
                } else {
                    ok_text(lines.join("\n"))
                }
            }
            Err(e) => error_text(format!("Grep failed: {}", e)),
        }
    }
}

pub(super) async fn tool_serial_clear(args: Value, state: &ServiceState) -> Value {
    let manager = &state.manager;
    let port = match resolve_port(&args, state).await {
        Ok(p) => p,
        Err(e) => return error_text(e),
    };
    match manager.clear_buffer_canonical(&port).await {
        Ok(()) => ok_text("Buffer cleared".into()),
        Err(e) => error_text(e.to_string()),
    }
}

/// 执行 JS 脚本(serial_script):code=临时执行调用方提供的源码(调通后可 save 落库),
/// name=执行脚本库(scripts.json)中已保存的脚本——二选一。旧名 serial_debug_script /
/// serial_run_script 为分发别名,同一分支语义。读到即快照——run 期间 save/delete
/// 覆盖同名脚本不影响本次执行(scripts_store 的 LOCK 只保证读不与写交错)。
pub(super) async fn tool_serial_script(
    args: Value,
    state: &ServiceState,
    write_gate: Option<ss_core::WriteGateFn>,
) -> Value {
    let code = args.get("code").and_then(|c| c.as_str());
    let name = args
        .get("name")
        .and_then(|v| v.as_str())
        .filter(|n| !n.is_empty());
    match (code, name) {
        (Some(_), Some(_)) => {
            error_text("code 与 name 二选一：code=临时执行源码，name=执行脚本库中的脚本".into())
        }
        (Some(code), None) => {
            // 运行时参数 args(注入脚本 args.<name>);缺省空。值非 string 的条目跳过。
            let run_args = supplied_run_args(args.get("args"));
            let script = ss_core::Script {
                description: None,
                group: None,
                params: Vec::new(),
                code: code.to_string(),
            };
            execute_script(state, &args, write_gate, script, run_args, None).await
        }
        (None, Some(name)) => {
            // name 查找先于 execute_script 内的闸门:属只读元数据访问(list 工具本可见),无害;
            // 执行能力仍统一由闸门拦截。
            let script = match crate::scripts_store::load().get(name) {
                Some(s) => s.clone(),
                None => {
                    return error_text(format!(
                        "无脚本「{name}」,用 serial_get_script(不传 name)查看可用脚本"
                    ))
                }
            };
            let run_args = merge_run_args(&script.params, args.get("args"));
            execute_script(state, &args, write_gate, script, run_args, Some(name)).await
        }
        (None, None) => {
            error_text("缺少 code(临时执行源码)或 name(脚本库中的脚本名),二选一".into())
        }
    }
}

/// 脚本执行统一路径(enable_scripting 闸门 → 扩展写闸 → resolve_port → 端口预检 →
/// 并发上限 → run_script → 日志随响应返回)。serial_script 的 code/name 两分支共用,
/// 执行 JS 的工具必经此路——闸门语义单一真相,新增执行类工具不会漏拦。
/// `script_name` 用于落盘日志文件命名(debug 临时执行为 None)。
/// `principal`：调用方身份（token），用于扩展的逐次写闸（脚本内 send/clear 逐次检查）。
async fn execute_script(
    state: &ServiceState,
    args: &Value,
    write_gate: Option<ss_core::WriteGateFn>,
    script: ss_core::Script,
    run_args: std::collections::HashMap<String, String>,
    script_name: Option<&str>,
) -> Value {
    let manager = &state.manager;
    if state.access.config().enabled || state.devices.has_private_devices() {
        return error_text("保护模式下请在本机执行脚本".into());
    }
    // 远程 MCP 路径强制闸门:服务器无认证,脚本执行须显式开启
    if !state
        .scripts
        .enable_scripting
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        return error_text("脚本执行未启用(settings.json 的 enable_scripting=false)".into());
    }
    let port = match resolve_port(args, state).await {
        Ok(p) => p,
        Err(e) => return error_text(e),
    };
    // 端口预检:未打开则脚本内 send 静默失败却显示"完成",误导。
    if !manager.is_open_canonical(&port).await || manager.is_disconnected_canonical(&port).await {
        return error_text(format!("端口 {} 未打开或已断开", port));
    }
    // 并发上限(同 WS):防 DoS。permit 借用 semaphore,持到 run_script 完成(函数返回即释放)。
    let _permit = match state.scripts.script_semaphore.try_acquire() {
        Ok(p) => p,
        Err(_) => return error_text("脚本执行并发已满,稍后再试".into()),
    };
    // 落盘策略唯一在 script_logs(开关开才 Some)。MCP 响应内日志有 200 条/16KiB 上限,
    // 落盘是找回超限日志的手段——outcome 带回实际写过的路径,拼进响应供 read_file 读回。
    let log_file = (state.scripts.log_file)(&port, script_name);
    // 逐次写闸：从扩展获取 gate 函数（topo-hub 租约闸注入），脚本内每次 send/clear 检查。

    let ss_core::ScriptRunOutcome {
        result,
        logs,
        log_file,
    } = ss_core::run_script(
        &port,
        &script,
        manager.clone(),
        run_args,
        log_file,
        write_gate,
    )
    .await;
    // 日志随结果返回(MCP 无实时推送出口):成功/失败/超时均拼上 log() 收集的输出,AI 才能调试脚本。
    // 空日志省略该段,避免噪音。
    let (mut text, ok) = match result {
        Ok(()) => (with_logs("脚本执行完成", &logs), true),
        Err(ref e) => (
            with_logs(&format!("脚本失败: {}", e.display_message()), &logs),
            false,
        ),
    };
    if let Some(p) = log_file {
        text.push_str(&format!(
            "\n完整日志已落盘: {}(超响应上限被截的日志可用 read_file 读回)",
            p.display()
        ));
    }
    if ok {
        ok_text(text)
    } else {
        error_text(text)
    }
}

/// 调用方显式提供的运行时参数(值非 string 的条目跳过,与 serial_script 的 code 分支一致)。
fn supplied_run_args(supplied: Option<&Value>) -> std::collections::HashMap<String, String> {
    let mut out = std::collections::HashMap::new();
    if let Some(Value::Object(m)) = supplied {
        for (k, v) in m {
            if let Some(s) = v.as_str() {
                out.insert(k.clone(), s.to_string());
            }
        }
    }
    out
}

/// 运行时参数合并:显式 args 优先;**key 缺失**才用脚本 params 声明的 default 填充。
/// 显式空串视为已提供、不覆盖 default(与 UI 表单语义一致);key 存在但值非 string
/// 也视为已提供(跳过值、不填 default,别把"值非 string"当"缺 key")。
/// select 的 default 不在 options 中也宽容填入——save 侧不校验 options,run 侧校验
/// 会造成"能存不能跑"的坑。
pub(super) fn merge_run_args(
    params: &[ss_core::ScriptParam],
    supplied: Option<&Value>,
) -> std::collections::HashMap<String, String> {
    let mut out = supplied_run_args(supplied);
    let present: std::collections::HashSet<&String> = match supplied {
        Some(Value::Object(m)) => m.keys().collect(),
        _ => std::collections::HashSet::new(),
    };
    for p in params {
        if !present.contains(&p.name) {
            if let Some(d) = &p.default {
                out.entry(p.name.clone()).or_insert_with(|| d.clone());
            }
        }
    }
    out
}

/// 拼接脚本日志到工具响应文本:有日志才附"脚本日志:"段,无日志原样返回(省噪音)。
fn with_logs(message: &str, logs: &[String]) -> String {
    if logs.is_empty() {
        message.to_string()
    } else {
        format!("{}\n\n脚本日志:\n{}", message, logs.join("\n"))
    }
}

// ===== 脚本库管理(纯数据,不碰串口、不受 enable_scripting 限制)=====
//
// save(含 delete)/get(含 list) 操作 scripts.json 配置文件,不执行任何 JS——故不经
// enable_scripting 闸门(该闸门语义是"是否允许远程执行 JS",防 RCE)。AI 调试好脚本后
// 经此落盘供日后复用。持久化的原子性/并发由 scripts_store 的进程内锁保证。

/// 脚本库写入:code=保存(或覆盖),delete=true=删除(幂等)——互斥。
/// 旧名 serial_delete_script 为分发别名,走原删除处理器。
pub(super) async fn tool_serial_save_script(
    args: Value,
    script_bus: &broadcast::Sender<()>,
) -> Value {
    let name = match args.get("name").and_then(|v| v.as_str()) {
        Some(n) if !n.is_empty() => n.to_string(),
        _ => return error_text("Missing required parameter: name".into()),
    };
    let delete = args
        .get("delete")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let code = match args.get("code").and_then(|v| v.as_str()) {
        Some(c) => c.to_string(),
        None => {
            return if delete {
                tool_serial_delete_script(args, script_bus).await
            } else {
                error_text("缺少 code(要保存的 JS 源码);删除该名脚本请传 delete=true".into())
            };
        }
    };
    if delete {
        return error_text("code 与 delete 互斥:保存传 code,删除只传 delete=true".into());
    }
    let description = args
        .get("description")
        .and_then(|v| v.as_str())
        .map(String::from);
    let group = args.get("group").and_then(|v| v.as_str()).map(String::from);
    // params 反序列化为 ScriptParam;格式不符则当空(宽松,不因 params 误填阻断保存)。
    let params: Vec<ss_core::ScriptParam> = args
        .get("params")
        .and_then(|p| serde_json::from_value(p.clone()).ok())
        .unwrap_or_default();
    let script = ss_core::Script {
        description,
        group,
        params,
        code,
    };
    match crate::scripts_store::upsert(&name, script) {
        Ok(Some(_)) => {
            let _ = script_bus.send(());
            ok_text(format!("已覆盖脚本「{}」", name))
        }
        Ok(None) => {
            let _ = script_bus.send(());
            ok_text(format!("已保存新脚本「{}」", name))
        }
        Err(e) => error_text(format!("保存失败: {}", e)),
    }
}

/// 查看脚本库:不传 name 列出全部脚本元数据(原 serial_list_scripts 并入,膨胀防护
/// 不含 code 全文);传 name 返回单个脚本完整定义(含 code)——AI 改写库脚本(save
/// 覆盖)前经此取原文。旧名 serial_list_scripts 为分发别名。
pub(super) async fn tool_serial_get_script(args: Value) -> Value {
    let map = crate::scripts_store::load();
    let name = args
        .get("name")
        .and_then(|v| v.as_str())
        .filter(|n| !n.is_empty());
    let Some(name) = name else {
        // 只回元数据,不含 code 全文(list 膨胀防护;code 在 save 时已由调用方掌握)。
        let entries: Vec<Value> = map
            .iter()
            .map(|(name, s)| {
                json!({
                    "name": name,
                    "description": s.description,
                    "group": s.group,
                    "params": s.params,
                })
            })
            .collect();
        return ok_text(serde_json::to_string_pretty(&entries).unwrap_or_else(|_| "[]".into()));
    };
    match map.get(name) {
        Some(s) => ok_text(
            serde_json::to_string_pretty(&json!({
                "name": name,
                "description": s.description,
                "group": s.group,
                "params": s.params,
                "code": s.code,
            }))
            .unwrap_or_else(|_| "{}".into()),
        ),
        None => error_text(format!("无脚本「{name}」,不传 name 可列出全部脚本")),
    }
}

pub(super) async fn tool_serial_delete_script(
    args: Value,
    script_bus: &broadcast::Sender<()>,
) -> Value {
    let name = match args.get("name").and_then(|v| v.as_str()) {
        Some(n) if !n.is_empty() => n.to_string(),
        _ => return error_text("Missing required parameter: name".into()),
    };
    match crate::scripts_store::remove(&name) {
        Ok(Some(_)) => {
            let _ = script_bus.send(());
            ok_text(format!("已删除脚本「{}」", name))
        }
        Ok(None) => ok_text(format!("无脚本「{}」(无需删除)", name)),
        Err(e) => error_text(format!("删除失败: {}", e)),
    }
}

// ===== helpers =====
