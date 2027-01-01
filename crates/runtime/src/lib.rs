//! Shared device connections. No product settings or listeners.
pub use ss_core::{
    EventBus, PortIo, PortOpener, SerialConfig, SerialError, SerialEvent, SerialManager, SessionId,
};
use ss_device::*;
pub use ss_device::{config::Storage, ssh, PortView};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::broadcast;
#[derive(Clone)]
pub struct DeviceRuntime {
    pub storage: Option<config::Storage>,
    pub manager: Arc<SerialManager>,
    pub event_bus: Arc<EventBus>,
    pub meta_bus: Arc<broadcast::Sender<()>>,
    pub devices: Arc<device::DeviceClientManager>,
    pub ssh: Arc<ssh::SshManager>,
    pub addresses: Arc<address::AddressResolver>,
    pub instance_id: Arc<str>,
}
impl DeviceRuntime {
    pub fn new(storage: &Storage, id: impl Into<Arc<str>>) -> Self {
        Self::assemble(Some(storage.clone()), id.into(), None)
    }
    /// Compatibility entry for hosts which may lack a configuration directory.
    /// New integrations should always pass their own Storage.
    pub fn assemble(
        storage: Option<Storage>,
        instance_id: Arc<str>,
        opener: Option<Arc<dyn PortOpener>>,
    ) -> Self {
        let build = || {
            let event_bus = Arc::new(EventBus::new(1024));
            let (meta_tx, _) = broadcast::channel(16);
            // 地址找回服务:SSH 与远程设备两个连接层共享同一实例(同一份扫描缓存与通知出口)
            let recovery = discovery::Recovery::local();
            let devices = Arc::new(
                device::DeviceClientManager::from_registry(
                    meta_tx.clone(),
                    instance_id.to_string(),
                )
                .with_recovery(recovery.clone()),
            );
            devices.bind(std::sync::Arc::downgrade(&devices)); // self-weak:client 握手学习上报用
            let ssh = Arc::new(ssh::SshManager::from_registry().with_recovery(recovery));
            let addresses = Arc::new(address::AddressResolver::new(
                Arc::clone(&devices),
                Arc::clone(&ssh),
                meta_tx.clone(),
                instance_id.clone(),
            ));
            let manager = Arc::new(SerialManager::with_key_resolver(
                event_bus.clone(),
                opener.unwrap_or_else(|| {
                    Arc::new(device::CompositeOpener::new(
                        Arc::clone(&devices),
                        Arc::clone(&ssh),
                    ))
                }),
                addresses.key_resolver_fn(),
            ));

            Self {
                storage: storage.clone(),
                manager,
                event_bus,
                meta_bus: Arc::new(meta_tx),
                devices,
                ssh,
                addresses,
                instance_id,
            }
        };
        match &storage {
            Some(root) => root.with(build),
            None => build(),
        }
    }
    pub fn subscribe(&self) -> broadcast::Receiver<SerialEvent> {
        self.event_bus.subscribe()
    }
    pub fn refresh_remotes(&self, remotes: &[ss_core::RemoteDevice]) {
        self.devices.update_registry(remotes);
        self.devices.start();
    }
    pub async fn acquire(
        &self,
        port: String,
        config: SerialConfig,
        session: SessionId,
    ) -> Result<ss_core::AcquireResult, SerialError> {
        self.manager.acquire(port, config, session).await
    }
    pub async fn release(
        &self,
        port: &str,
        session: SessionId,
    ) -> Result<ss_core::ReleaseOutcome, SerialError> {
        self.manager.release(port, session).await
    }
    pub async fn force_close_others(
        &self,
        port: &str,
        keep: &std::collections::HashSet<SessionId>,
    ) -> Result<Vec<SessionId>, SerialError> {
        self.manager.force_close_others(port, keep).await
    }

    /// Terminal for all clones. Drain product sessions before calling this.
    pub async fn close(&self) -> Result<(), String> {
        let (ports, watcher, remote, ssh, scan) = tokio::join!(
            wait("serial ports / scripts", self.manager.shutdown()),
            wait("address watcher", self.addresses.shutdown()),
            wait("remote reconnect", self.devices.shutdown()),
            wait("SSH sessions", self.ssh.shutdown()),
            wait("network scan", self.ssh.recovery().scanner().shutdown())
        );
        let pending = [ports, watcher, remote, ssh, scan]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        if pending.is_empty() {
            Ok(())
        } else {
            Err(format!("shutdown timeout: {}", pending.join(", ")))
        }
    }
}
async fn wait(
    name: &'static str,
    task: impl std::future::Future<Output = ()>,
) -> Option<&'static str> {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .err()
        .map(|_| name)
}
/// 列出端口并组合别名，返回面向客户端的 PortView。三条 list 路径（REST / WS / Tauri）共用。
///
/// 合并三个来源:
/// 1. 本地桶:manager.list_ports()(本机枚举 + 本地占有状态)+ ports.json 别名;
/// 2. 远端设备桶:DeviceClient 缓存的远端 PortView(远端别名透传——别名归端口
///    所在机器),键 = compose(devId, 远端线名)。**多级条目透传**,环检测与深度
///    上限见 [`passthrough_port_key`]——否则自连/互注册时列表每轮上报自我复制
///    (回声环,4→8→12…);多级级联的口(`devB::devC::COM3`)归直连设备分组平铺;
/// 3. 本地占有权快照覆盖 opened/disconnected——**本地为唯一真相**
///    (远端 WS 断后其缓存是陈旧的,红标以本地 drainer 为准)。
///    holders **不**覆盖:远端设备端口的权威占用数在远端 hub(本地值只计本机附着
///    会话,覆盖会把 hub 的真实人数盖小——PC3 远程开 PC1 端口时显示 1 而非 3);
///    设备离线后 holders 停留在最后一次缓存值,红标已表明状态不可信,无需兜底。
pub async fn list_ports_with_meta(state: &DeviceRuntime) -> Vec<PortView> {
    let meta = state
        .storage
        .as_ref()
        .map_or_else(port_meta_store::load, |root| {
            port_meta_store::load_at(root.root())
        });
    let local_device = local_device_view();
    let mut views: Vec<PortView> = state
        .manager
        .list_ports()
        .await
        .into_iter()
        .map(|info| {
            let alias = meta
                .get(bare_name_of(&info.name))
                .and_then(|m| m.alias.clone());
            PortView {
                locked: None,
                access_tls_port: None,
                info,
                alias,
                kind: Some("serial".into()),
                instance: None,
                device: Some(local_device.clone()),
            }
        })
        .collect();
    // 远端桶(键加本设备段;后缀保持远端线名)。多级条目透传,环/超深由谓词判定
    // (语义判据用本机实例 id);线名已在 DeviceClient 入站归一(剥遗留 local::)。
    // 远端桶缓存本身不过滤(二级条目量级极小),谓词在两处消费点兜底。
    // device 改写:直连设备的行(对端自称本机的串口/旧版对端缺字段)换成直连
    // 设备视角;对端自己的 SSH/远端设备原样透传(绝对属主不变量,见改写函数注释)。
    let direct_devices: HashMap<String, DeviceView> = state
        .devices
        .device_views()
        .into_iter()
        .map(|(d, online)| {
            let addr = format!("{}:{}", d.host, d.port);
            (
                d.id.clone(),
                DeviceView {
                    id: d.id.clone(),
                    label: d
                        .nickname
                        .clone()
                        .filter(|n| !n.trim().is_empty())
                        .unwrap_or(addr.clone()),
                    detail: Some(addr),
                    via: "remote".into(),
                    online: Some(online),
                },
            )
        })
        .collect();
    for (dev_id, ports) in state.devices.remote_buckets() {
        for pv in ports {
            let Some(name) = passthrough_port_key(&dev_id, &pv.info.name, &state.instance_id)
            else {
                continue; // 环(段重复/绕回)或超深,不透传
            };
            let mut device = pv
                .device
                .clone()
                .or_else(|| legacy_origin_view(&pv.info.name));
            if let Some(direct) = direct_devices.get(&dev_id) {
                rewrite_remote_device(&mut device, direct);
            }
            views.push(PortView {
                locked: None,
                access_tls_port: None,
                info: ss_core::PortInfo { name, ..pv.info },
                alias: pv.alias,
                kind: pv.kind,
                instance: pv.instance,
                device,
            });
        }
    }
    // SSH 桶(第三来源):注册表端点行 + manager 快照中的已开实例行(shell@N)。
    // 端点行是静态定义(opened 由下方快照覆盖);实例行是运行时产物——从快照按
    // 设备前缀补入(快照是唯一真相:opened/holders/disconnected 直接可用),
    // 别名取内存实例别名表。reopen 的 disconnected 实例同样在快照 → 同样可见。
    // 注册表快照取一次:端点行/实例行的 kind/device 共用。
    let ssh_regs = state.ssh.registry_snapshot();
    for rec in &ssh_regs {
        let device = ssh_device_view(rec);
        for ep in &rec.endpoints {
            views.push(PortView {
                locked: None,
                access_tls_port: None,
                info: ss_core::PortInfo {
                    hardware: None,
                    name: ss_core::compose_port_key(&rec.id, &ep.name),
                    opened: false,
                    holders: 0,
                    disconnected: false,
                },
                alias: ep.alias.clone(),
                kind: Some(endpoint_kind(&ep.r#type)),
                instance: None,
                device: Some(device.clone()),
            });
        }
    }
    let snap: HashMap<String, ss_core::PortInfo> = state
        .manager
        .snapshot_open_states()
        .await
        .into_iter()
        .map(|p| (p.name.clone(), p))
        .collect();
    let ssh_by_id: HashMap<&str, &ssh::SshHostRecord> =
        ssh_regs.iter().map(|r| (r.id.as_str(), r)).collect();
    for (name, info) in &snap {
        let (first, rest) = ss_core::split_port_key(name);
        if let Some(rec) = ssh_by_id.get(first) {
            // 实例行的 kind 按端点定义(shell@2 → shell 的 type);端点被删的
            // 残留实例兜底 "ssh"。
            let base = rest.split('@').next().unwrap_or(rest);
            let kind = rec
                .endpoints
                .iter()
                .find(|e| e.name == base)
                .map(|e| endpoint_kind(&e.r#type))
                .unwrap_or_else(|| "ssh".into());
            match views.iter_mut().find(|v| v.info.name == *name) {
                // 端点定义行已占此名(shell 基端点):回填 holders——apply_local_override
                // 刻意不覆盖 holders(远端桶权威在远端 hub),SSH 行的权威恰是本地快照
                Some(existing) => existing.info.holders = info.holders,
                None => views.push(PortView {
                    locked: None,
                    access_tls_port: None,
                    info: info.clone(),
                    alias: state.ssh.instance_alias_of(name),
                    kind: Some(kind),
                    instance: instance_no(rest),
                    device: Some(ssh_device_view(rec)),
                }),
            }
        }
    }
    // 本地占有权覆盖远端桶/SSH 端点行的运行时状态(见函数头注释第 3 条;snap 已在
    // SSH 实例行补入前计算——实例行本身来自快照,无需覆盖)
    apply_local_override(&mut views, &snap);
    // 实例别名惰性回收:快照是已开端口全集,已关实例的别名不再驻留内存表/寻址
    // 索引(回收时机为下一次列表合并,非事件驱动——足够:陈旧窗口只到下次 list)。
    state.ssh.retain_instance_aliases(|k| snap.contains_key(k));
    views
}

/// opened/disconnected 以本地快照为唯一真相(远端 WS 断后缓存陈旧,红标以本地
/// drainer 为准);holders 保留远端桶缓存值(权威占用数在远端 hub,见
/// [`list_ports_with_meta`] 头注释)。抽成纯函数供回归测试直测覆盖语义。
pub fn apply_local_override(views: &mut [PortView], snap: &HashMap<String, ss_core::PortInfo>) {
    for v in views.iter_mut() {
        if let Some(info) = snap.get(&v.info.name) {
            v.info.opened = info.opened;
            v.info.disconnected = info.disconnected;
        }
    }
}
/// 设置端口别名并广播元数据变更：写 ports.json 后向 meta_bus 发一次通知，
/// 让所有已连 WS 客户端和本地 Tauri UI 刷新列表。alias 写入的唯一入口（Tauri 命令 / WS action 共用）。
/// 端口键为复合键:本机端口写本地 ports.json(裸名键);SSH 端点写注册表(别名归端点
/// 定义,实例行 shell@N 拒绝);远端设备端口经设备连接转发 set_alias(写远端 ports.json
/// ——别名归端口所在机器)。
pub fn set_alias_and_notify(
    state: &DeviceRuntime,
    port: &str,
    alias: Option<String>,
) -> Result<(), String> {
    validate_alias(&alias)?;
    match ss_core::split_port_key(port) {
        (ss_core::LOCAL_DEVICE_ID, name) => {
            let save = || port_meta_store::set_alias(name, alias);
            match state.storage.as_ref() {
                Some(root) => root.with(save),
                None => save(),
            }?;
            let _ = state.meta_bus.send(());
            Ok(())
        }
        (dev, rest) if state.ssh.has_host(dev) => {
            // 端点命中写注册表(落盘);实例命中写内存表(运行时生灭)
            state.ssh.set_ssh_alias(dev, rest, alias)?;
            let _ = state.meta_bus.send(());
            Ok(())
        }
        (dev, rest) => {
            // 远端写入成功后远端回 meta_changed → DeviceClient 重拉 → 缓存 diff →
            // 本地 meta_bus(变更传播一轮收敛,不在此直接扇出——防自连回授环)
            state.devices.set_alias_blocking(dev, rest, alias)
        }
    }
}

/// 别名合法性校验(set_alias 唯一写入口的闸门):
/// - 含 `::` 会污染复合键首段切分(别名只按裸名整串匹配,含分隔符即成不可达死名字);
/// - 与真实枚举串口名冲突会让寻址产生歧义(Windows 串口名大小写不敏感,一并比对)。
///
/// 注:此校验只管本机写入的别名;远端设备的别名归远端校验——跨机同名冲突由
/// AddressResolver 的"真实名恒优先于别名"在解析侧兜底。
pub fn validate_alias(alias: &Option<String>) -> Result<(), String> {
    let Some(a) = alias else {
        return Ok(()); // None = 清除,合法
    };
    if a.contains(ss_core::PORT_KEY_SEP) {
        return Err(format!(
            "别名不能包含「{0}」(复合键分隔符): {a}",
            ss_core::PORT_KEY_SEP
        ));
    }
    if ss_core::serial::list_port_names()
        .iter()
        .any(|p| p.eq_ignore_ascii_case(a))
    {
        return Err(format!("别名「{a}」与真实串口名冲突,请换一个"));
    }
    Ok(())
}
