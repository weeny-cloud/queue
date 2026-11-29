use super::*;
use std::collections::{BinaryHeap, VecDeque};

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Status {
    Running,
    Completed,
    Cancelled,
    Failed,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Task {
    handle: String,
    source: String,
    destination: Option<(u64, String)>,
    status: Status,
    failure: Option<String>,
    rate: i64,
    started: i64,
    last_tick: i64,
    through: u64,
    moved: u64,
    total: usize,
}

impl Task {
    pub fn save(self, tasks: &mut VecDeque<Self>) {
        if let Some(existing) = tasks.iter_mut().find(|t| t.handle == self.handle) {
            *existing = self;
        } else {
            tasks.push_front(self);
            tasks.truncate(10);
        }
    }
    fn response(&self) -> Value {
        let mut result = json!({
            "SourceArn": self.source, "Status": self.status,
            "MaxNumberOfMessagesPerSecond": self.rate, "StartedTimestamp": self.started,
            "ApproximateNumberOfMessagesMoved": self.moved,
            "ApproximateNumberOfMessagesToMove": self.total,
        });
        if self.status == Status::Running {
            result["TaskHandle"] = json!(self.handle);
        }
        if let Some((_, arn)) = &self.destination {
            result["DestinationArn"] = json!(arn);
        }
        if let Some(reason) = &self.failure {
            result["FailureReason"] = json!(reason);
        }
        result
    }
}

impl Journal {
    fn id_for_arn(&self, ctx: &Context, arn: &str) -> Result<u64> {
        let name = arn.rsplit(':').next().unwrap_or("");
        if ctx.arn(name) != arn {
            return Err(Error::invalid("Expected an ARN for a local queue"));
        }
        self.index
            .names
            .get(name)
            .copied()
            .ok_or_else(|| Error::bad("ResourceNotFoundException", "Queue does not exist"))
    }

    pub(super) fn redrive(
        &mut self,
        ctx: &Context,
        op: &str,
        p: &Value,
        now: i64,
    ) -> Result<Value> {
        if op == "CancelMessageMoveTask" {
            let handle = text(p, "TaskHandle")?;
            let (q, mut task) = self
                .index
                .moves
                .iter()
                .find_map(|(q, tasks)| {
                    tasks
                        .iter()
                        .find(|t| t.handle == handle && t.status == Status::Running)
                        .map(|task| (*q, task.clone()))
                })
                .ok_or_else(|| {
                    Error::bad(
                        "ResourceNotFoundException",
                        "No running task with that handle",
                    )
                })?;
            task.status = Status::Cancelled;
            let moved = task.moved;
            self.record(Record::MoveTask(q, task), &[])?;
            return Ok(json!({"ApproximateNumberOfMessagesMoved":moved}));
        }
        let arn = text(p, "SourceArn")?;
        let q = self.id_for_arn(ctx, arn)?;
        let tasks = self.index.moves.get(&q);
        if op == "ListMessageMoveTasks" {
            let max = number(p.get("MaxResults"), 10, 1, 10, "MaxResults")? as usize;
            let results: Vec<_> = tasks
                .into_iter()
                .flatten()
                .take(max)
                .map(Task::response)
                .collect();
            return Ok(json!({"Results":results}));
        }
        if tasks.is_some_and(|tasks| tasks.iter().any(|t| t.status == Status::Running)) {
            return Err(Error::bad(
                "UnsupportedOperation",
                "A movement task is already running for this queue",
            ));
        }
        let source = &self.index.queues[&q];
        let configured_dlq = self.index.queues.values().any(|queue| {
            queue.attrs["RedrivePolicy"]
                .as_str()
                .and_then(|policy| serde_json::from_str::<Value>(policy).ok())
                .is_some_and(|policy| policy["deadLetterTargetArn"] == arn)
        });
        if !configured_dlq
            && !source
                .ready
                .iter()
                .any(|(_, seq)| self.index.jobs[seq].state.origin.is_some())
        {
            return Err(Error::invalid(
                "SourceArn must identify a local dead-letter queue",
            ));
        }
        let destination = if p.get("DestinationArn").is_some() {
            let arn = text(p, "DestinationArn")?;
            let id = self.id_for_arn(ctx, arn)?;
            if id == q || source.fifo.is_some() != self.index.queues[&id].fifo.is_some() {
                return Err(Error::invalid(
                    "Destination must be a different queue of the same type",
                ));
            }
            Some((id, arn.to_owned()))
        } else {
            None
        };
        let rate = number(
            p.get("MaxNumberOfMessagesPerSecond"),
            500,
            1,
            500,
            "MaxNumberOfMessagesPerSecond",
        )?;
        let total = source
            .ready
            .iter()
            .filter(|(_, seq)| self.index.jobs[seq].state.expires > now)
            .count();
        let task = Task {
            handle: self.new_id(),
            source: arn.to_owned(),
            destination,
            status: Status::Running,
            failure: None,
            rate,
            started: now,
            last_tick: now,
            through: self.index.next,
            moved: 0,
            total,
        };
        let handle = task.handle.clone();
        self.record(Record::MoveTask(q, task), &[])?;
        Ok(json!({"TaskHandle":handle}))
    }

    pub(super) fn advance_moves(&mut self, now: i64) -> Result<bool> {
        let active: Vec<_> = self
            .index
            .moves
            .iter()
            .filter_map(|(q, tasks)| {
                tasks
                    .front()
                    .filter(|t| t.status == Status::Running)
                    .map(|t| (*q, t.clone()))
            })
            .collect();
        let mut changed = false;
        for (q, mut task) in active {
            let elapsed = now.saturating_sub(task.last_tick).max(0);
            let budget = (elapsed.saturating_mul(task.rate) / 1000).min(500) as usize;
            if budget == 0 {
                continue;
            }
            let source = &self.index.queues[&q];
            // Sequence order matters for a FIFO replay. Stop at the first leased
            // or delayed source message so a retry cannot overtake it.
            let mut ids = BinaryHeap::with_capacity(budget);
            let mut remaining = 0;
            for &(_, id) in source.ready.iter().filter(|(_, seq)| *seq <= task.through) {
                remaining += 1;
                if ids.len() < budget {
                    ids.push(id);
                } else if let Some(mut last) = ids.peek_mut()
                    && id < *last
                {
                    *last = id;
                }
            }
            let mut processed = 0;
            for seq in ids.into_sorted_vec() {
                let state = &self.index.jobs[&seq].state;
                if state.ready > now {
                    break;
                }
                let target = task
                    .destination
                    .as_ref()
                    .map(|(id, _)| *id)
                    .or(state.origin);
                let Some(target) =
                    target.filter(|id| *id != q && self.index.queues.contains_key(id))
                else {
                    task.status = Status::Failed;
                    task.failure =
                        Some("Destination queue is unavailable for a source message".into());
                    break;
                };
                let mut next = state.clone();
                next.id = self.new_id();
                next.queue = target;
                next.sent = now;
                next.ready = now;
                next.expires =
                    now + 1000 * attr(&self.index.queues[&target].attrs, "MessageRetentionPeriod");
                next.count = 0;
                next.first = 0;
                next.receipt = None;
                next.origin = None;
                let id = self.index.allocate();
                task.moved += 1;
                task.last_tick = now;
                self.record(Record::Replay(q, task.clone(), seq, id, next), &[])?;
                changed = true;
                processed += 1;
            }
            if remaining == processed {
                task.status = Status::Completed;
            }
            if task.status != Status::Running {
                self.record(Record::MoveTask(q, task), &[])?;
            }
        }
        Ok(changed)
    }
}
