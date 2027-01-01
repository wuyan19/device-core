//! 显式配置根。独立宿主可为尚未迁移的无参 API 安装一次默认值。
use std::{
    path::{Path, PathBuf},
    sync::OnceLock,
};

pub const CONFIG_DIR_ENV: &str = "SERIAL_STUDIO_CONFIG_DIR";
static HOST: OnceLock<Storage> = OnceLock::new();

#[derive(Clone, Debug)]
pub struct Storage(PathBuf);

impl Storage {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, String> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)
            .map_err(|e| format!("创建配置目录 {} 失败: {e}", dir.display()))?;
        Ok(Self(std::path::absolute(dir).map_err(|e| e.to_string())?))
    }
    pub fn root(&self) -> &Path {
        &self.0
    }

    /// 仅供独立可执行程序启动时使用。多实例调用方直接传 Storage。
    pub fn install_host(&self) -> Result<(), String> {
        let host = HOST.get_or_init(|| self.clone());
        if host.root() != self.root() {
            return Err("宿主配置目录已初始化".into());
        }
        Ok(())
    }

    /// 旧版同步存储函数的过渡入口。作用域仅覆盖本次同步调用，不能跨 await。
    pub fn with<T>(&self, f: impl FnOnce() -> T) -> T {
        CURRENT.sync_scope(self.clone(), f)
    }

    /// 只覆盖被包装的 Future。后台任务必须显式携带所属实例。
    pub async fn scope<F: std::future::Future>(&self, f: F) -> F::Output {
        CURRENT.scope(self.clone(), f).await
    }

    pub fn current() -> Option<Self> {
        CURRENT
            .try_with(Clone::clone)
            .ok()
            .or_else(|| HOST.get().cloned())
            .or_else(|| legacy_root().and_then(|dir| Self::open(dir).ok()))
    }
}

tokio::task_local! { static CURRENT: Storage; }

pub fn config_dir() -> Option<PathBuf> {
    Storage::current().map(|s| s.0)
}

fn legacy_root() -> Option<PathBuf> {
    // 无宿主的旧调用方保持 SS 的默认行为。
    std::env::var_os(CONFIG_DIR_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| dirs::config_dir().map(|dir| dir.join("serial-studio")))
}
