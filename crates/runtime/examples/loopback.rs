//! cargo run --locked -p device-runtime --example loopback
use device_runtime::*;
use std::{
    io::{self, Read, Write},
    sync::{mpsc, Arc, Mutex},
    time::Duration,
};

#[derive(Clone)]
struct Echo(mpsc::Sender<u8>, Arc<Mutex<mpsc::Receiver<u8>>>);
impl Read for Echo {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        buf[0] = self
            .1
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_millis(10))
            .map_err(|_| io::ErrorKind::TimedOut)?;
        Ok(1)
    }
}
impl Write for Echo {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        for b in data {
            self.0.send(*b).map_err(|_| io::ErrorKind::BrokenPipe)?;
        }
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl PortIo for Echo {
    fn try_clone(&self) -> io::Result<Box<dyn PortIo>> {
        Ok(Box::new(self.clone()))
    }
}
pub struct Mock;
impl PortOpener for Mock {
    fn open(&self, _: &str, _: &SerialConfig) -> Result<Box<dyn PortIo>, SerialError> {
        let (tx, rx) = mpsc::channel();
        Ok(Box::new(Echo(tx, Arc::new(Mutex::new(rx)))))
    }
}
pub async fn exchange(rt: &DeviceRuntime, release: bool) {
    let session = SessionId::next();
    let mut events = rt.subscribe();
    rt.acquire("mock".into(), Default::default(), session)
        .await
        .unwrap();
    rt.manager
        .write("mock".into(), vec![42].into())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let SerialEvent::DataReceived { data, .. } = events.recv().await.unwrap() {
                assert_eq!(data, [42]);
                break;
            }
        }
    })
    .await
    .unwrap();
    if release {
        rt.release("mock", session).await.unwrap();
    }
}

#[tokio::main]
async fn main() {
    let dir = std::env::temp_dir().join(format!(
        "device-runtime-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let storage = Storage::open(&dir).unwrap();
    let rt = DeviceRuntime::assemble(Some(storage), "example".into(), Some(Arc::new(Mock)));
    exchange(&rt, true).await;
    rt.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    println!("loopback OK");
}
