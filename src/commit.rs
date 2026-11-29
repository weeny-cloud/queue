//! Drain pending confirmations behind one disk barrier while the queue writer
//! stages the next group. All reads are ordered behind prior writes too.
use crate::{Job, Waiters, error};
use serde_json::Value;
use std::{
    fs::File,
    sync::{
        Arc,
        mpsc::{self, SyncSender},
    },
};

pub(super) struct Replies(pub Vec<Job>, pub Vec<error::Result<Value>>);
impl Replies {
    pub fn send(self, wake: &Waiters) {
        for (job, answer) in self.0.into_iter().zip(self.1) {
            if let Ok(v) = &answer {
                wake.committed(&job, v);
            }
            let _ = job.reply.send(answer.map(|v| (v, job.work)));
        }
    }
}
enum Work {
    Complete(Option<Arc<File>>, Replies),
    Fence(SyncSender<()>),
}
pub(super) struct Committer(SyncSender<Work>);
impl Committer {
    pub fn start(wake: Waiters) -> Self {
        let (tx, rx) = mpsc::sync_channel(64);
        std::thread::Builder::new()
            .name("journal-sync".into())
            .spawn(move || {
                let mut work = Vec::with_capacity(64);
                while let Ok(first) = rx.recv() {
                    work.push(first);
                    work.extend(rx.try_iter().take(63));
                    // The caller fences all outstanding work before replacing a file.
                    if let Some(f) = work.iter().find_map(|w| match w {
                        Work::Complete(Some(f), _) => Some(f),
                        _ => None,
                    }) && let Err(e) = f.sync_data()
                    {
                        eprintln!("Cannot establish journal durability: {e}");
                        std::process::exit(1);
                    }
                    for w in work.drain(..) {
                        match w {
                            Work::Complete(_, r) => r.send(&wake),
                            Work::Fence(tx) => {
                                let _ = tx.send(());
                            }
                        }
                    }
                }
            })
            .expect("start journal sync worker");
        Self(tx)
    }
    pub fn complete(&self, file: Option<Arc<File>>, replies: Replies) {
        self.0
            .send(Work::Complete(file, replies))
            .expect("journal sync worker");
    }
    pub fn fence(&self) {
        let (tx, rx) = mpsc::sync_channel(1);
        self.0.send(Work::Fence(tx)).expect("journal sync worker");
        rx.recv().expect("journal sync fence");
    }
}
