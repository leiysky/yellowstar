use std::future::Future;
use std::pin::Pin;

use tokio::sync::{mpsc, oneshot};

use crate::core::CoreId;

type BoxedTask = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
type TaskFactory = Box<dyn FnOnce() -> BoxedTask + Send + 'static>;

enum Message {
    /// Execute a task on the target core.
    Execute(TaskFactory),
    /// Shutdown signal.
    Shutdown,
}

/// Per-core sender handle. Cloneable and Send.
#[derive(Clone)]
pub(crate) struct CoreSender {
    tx: mpsc::UnboundedSender<Message>,
}

/// Per-core receiver. Owned by each core's runtime loop.
pub(crate) struct CoreReceiver {
    rx: mpsc::UnboundedReceiver<Message>,
}

/// The SMP channel infrastructure: one channel per core.
pub(crate) struct SmpQueues {
    senders: Vec<CoreSender>,
}

impl SmpQueues {
    /// Create `n` pairs of (sender, receiver).
    pub fn new(n: usize) -> (Self, Vec<CoreReceiver>) {
        let mut senders = Vec::with_capacity(n);
        let mut receivers = Vec::with_capacity(n);
        for _ in 0..n {
            let (tx, rx) = mpsc::unbounded_channel();
            senders.push(CoreSender { tx });
            receivers.push(CoreReceiver { rx });
        }
        (SmpQueues { senders }, receivers)
    }

    pub fn core_count(&self) -> usize {
        self.senders.len()
    }

    /// Get a sender for a specific core.
    pub fn sender(&self, core: CoreId) -> &CoreSender {
        &self.senders[core]
    }
}

impl CoreSender {
    /// Submit a fire-and-forget async task to the target core.
    pub fn submit<F, Fut>(&self, f: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let factory: TaskFactory = Box::new(move || Box::pin(f()));
        let _ = self.tx.send(Message::Execute(factory));
    }

    /// Submit an async task and wait for the result via a oneshot channel.
    pub fn submit_with_result<F, Fut, R>(&self, f: F) -> oneshot::Receiver<R>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: Send + 'static,
    {
        let (result_tx, result_rx) = oneshot::channel();
        let factory: TaskFactory = Box::new(move || {
            Box::pin(async move {
                let val = f().await;
                let _ = result_tx.send(val);
            })
        });
        let _ = self.tx.send(Message::Execute(factory));
        result_rx
    }

    /// Send shutdown signal.
    pub fn shutdown(&self) {
        let _ = self.tx.send(Message::Shutdown);
    }
}

impl CoreReceiver {
    /// Run the receive loop: spawn incoming tasks, stop on Shutdown.
    pub async fn run(mut self) {
        while let Some(msg) = self.rx.recv().await {
            match msg {
                Message::Execute(factory) => {
                    let fut = factory();
                    tokio::task::spawn(fut);
                }
                Message::Shutdown => break,
            }
        }
    }
}
