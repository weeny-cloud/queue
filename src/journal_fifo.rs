use super::*;
use sha2::{Digest, Sha256};

pub(super) const DEDUP_WINDOW: i64 = 300_000;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Message {
    pub group: String,
    pub dedup: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Confirmation {
    pub expires: i64,
    pub seq: u64,
    pub id: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Attempt {
    pub expires: i64,
    pub jobs: Vec<(u64, String, i64)>,
}

#[derive(Default)]
pub(super) struct QueueState {
    groups: HashMap<String, Group>,
    ready: BTreeSet<(i64, u64)>,
    pub dedup: HashMap<(String, String), Confirmation>,
    pub attempts: HashMap<String, Attempt>,
}

#[derive(Default)]
struct Group {
    members: BTreeSet<u64>,
    leases: BTreeSet<(i64, u64)>,
    head_ready: i64,
}

impl Group {
    fn scheduled(&self) -> Option<(i64, u64)> {
        let seq = *self.members.first()?;
        let ready = self
            .leases
            .last()
            .map_or(self.head_ready, |(t, _)| self.head_ready.max(*t));
        Some((ready, seq))
    }
}

impl QueueState {
    pub fn prune_retry_state(&mut self, now: i64) -> u64 {
        // Estimate the bytes a compacted journal would still have to keep.
        // FIFO identifiers are printable ASCII and JSON can at most double their length.
        let mut retained = 0;
        self.dedup.retain(|(group, token), confirmation| {
            if confirmation.expires <= now {
                return false;
            }
            retained += 160 + 2 * (group.len() + token.len()) as u64;
            true
        });
        self.attempts.retain(|token, attempt| {
            if attempt.expires <= now {
                return false;
            }
            retained += 112 + 2 * token.len() as u64 + 96 * attempt.jobs.len() as u64;
            true
        });
        retained
    }

    pub fn update(&mut self, state: &JobState, seq: u64, jobs: &HashMap<u64, Entry>, insert: bool) {
        let key = &state.fifo.as_ref().expect("FIFO message").group;
        let group = self.groups.entry(key.clone()).or_default();
        if let Some(old) = group.scheduled() {
            self.ready.remove(&old);
        }
        if insert {
            group.members.insert(seq);
            if state.receipt.is_some() {
                group.leases.insert((state.ready, seq));
            }
        } else {
            group.members.remove(&seq);
            group.leases.remove(&(state.ready, seq));
        }
        if let Some(head) = group.members.first() {
            group.head_ready = if *head == seq {
                state.ready
            } else {
                jobs[head].state.ready
            };
            self.ready.insert(group.scheduled().expect("group head"));
        } else {
            self.groups.remove(key);
        }
    }

    pub fn receive(&self, jobs: &HashMap<u64, Entry>, max: usize, now: i64) -> Vec<u64> {
        let mut ids = Vec::with_capacity(max);
        for &(_, head) in self.ready.iter().take_while(|(t, _)| *t <= now) {
            let key = &jobs[&head].state.fifo.as_ref().expect("FIFO head").group;
            ids.extend(
                self.groups[key]
                    .members
                    .iter()
                    .copied()
                    .take_while(|seq| jobs[seq].state.ready <= now)
                    .take(max - ids.len()),
            );
            if ids.len() == max {
                break;
            }
        }
        ids
    }

    pub fn next(&self) -> Option<i64> {
        self.ready.first().map(|(time, _)| *time)
    }
}

pub(super) fn queue_attrs(
    attrs: &mut Value,
    input: &Value,
    name: &str,
    create: bool,
) -> Result<Value> {
    let mut common = input.clone();
    let Some(input) = common.as_object_mut() else {
        return Ok(common);
    };
    let fifo = input.remove("FifoQueue");
    if let Some(value) = &fifo
        && (!create
            || value.as_str()
                != Some(if name.ends_with(".fifo") {
                    "true"
                } else {
                    "false"
                }))
    {
        return Err(Error::invalid(
            "FifoQueue is fixed at creation and requires a matching queue name",
        ));
    }
    if create && name.ends_with(".fifo") {
        if fifo.is_none() {
            return Err(Error::invalid(
                "Set FifoQueue=true when creating a .fifo queue",
            ));
        }
        attrs["FifoQueue"] = json!("true");
        attrs["ContentBasedDeduplication"] = json!("false");
        attrs["DeduplicationScope"] = json!("queue");
        attrs["FifoThroughputLimit"] = json!("perQueue");
    }
    for (key, choices) in [
        ("ContentBasedDeduplication", ["true", "false"]),
        ("DeduplicationScope", ["queue", "messageGroup"]),
        ("FifoThroughputLimit", ["perQueue", "perMessageGroupId"]),
    ] {
        if let Some(value) = input.remove(key) {
            if !api::is_fifo(attrs) || !value.as_str().is_some_and(|v| choices.contains(&v)) {
                return Err(Error::invalid(format!("Invalid {key}")));
            }
            attrs[key] = value;
        }
    }
    if attrs["FifoThroughputLimit"] == "perMessageGroupId"
        && attrs["DeduplicationScope"] != "messageGroup"
    {
        return Err(Error::invalid(
            "perMessageGroupId requires messageGroup deduplication",
        ));
    }
    Ok(common)
}

pub(super) fn message(p: &Value, attrs: &Value, body: &str) -> Result<Message> {
    let group = api::fifo_token(p, "MessageGroupId")?.to_owned();
    let dedup = if p.get("MessageDeduplicationId").is_none()
        && attrs["ContentBasedDeduplication"] == "true"
    {
        hex::encode(Sha256::digest(body.as_bytes()))
    } else {
        api::fifo_token(p, "MessageDeduplicationId")?.to_owned()
    };
    Ok(Message { group, dedup })
}

pub(super) fn add_attributes(p: &Value, response: &mut Value, m: &Message, seq: u64) {
    for (key, value) in [
        ("MessageGroupId", m.group.clone()),
        ("MessageDeduplicationId", m.dedup.clone()),
        ("SequenceNumber", seq.to_string()),
    ] {
        if api::wants_attribute(p, key) {
            response["Attributes"][key] = json!(value);
        }
    }
}
