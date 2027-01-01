//! A closed group refuses new work. Tokens also cover blocking workers.
use std::sync::{Arc, Mutex};
use tokio_util::{
    sync::CancellationToken,
    task::{task_tracker::TaskTrackerToken, TaskTracker},
};

#[derive(Clone, Default)]
pub struct Tasks {
    tracker: TaskTracker,
    stop: CancellationToken,
    gate: Arc<Mutex<()>>,
}
pub use tokio_util::task::task_tracker::TaskTrackerToken as Worker;
impl Tasks {
    pub fn cancellation(&self) -> CancellationToken {
        self.stop.child_token()
    }

    pub fn enter(&self) -> Option<TaskTrackerToken> {
        let _guard = self.gate.lock().unwrap();
        (!self.stop.is_cancelled()).then(|| self.tracker.token())
    }
    pub fn spawn(
        &self,
        task: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let token = self.enter()?;
        let stop = self.stop.clone();
        Some(tokio::spawn(async move {
            let _token = token;
            tokio::select! {biased; _=stop.cancelled()=>{},_=task=>{}}
        }))
    }
    pub fn cancel(&self) {
        let _guard = self.gate.lock().unwrap();
        self.stop.cancel();
        self.tracker.close();
    }
    pub async fn shutdown(&self) {
        self.cancel();
        self.tracker.wait().await;
    }
}
