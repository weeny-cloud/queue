use crate::{
    error::{Error, Result},
    payload::{attr_digest, md5hex},
};
use serde_json::{Value, json};
pub struct Context {
    pub base: String,
    pub region: String,
}
impl Context {
    pub(crate) fn arn(&self, name: &str) -> String {
        format!("arn:aws:sqs:{}:000000000000:{name}", self.region)
    }
    pub(crate) fn url(&self, name: &str) -> String {
        format!("{}/000000000000/{name}", self.base)
    }
    pub(crate) fn apply_attrs(
        &self,
        a: &mut Value,
        input: &Value,
        name: &str,
        check_queue: impl Fn(&str) -> Result<()>,
    ) -> Result<()> {
        if input.is_null() {
            return Ok(());
        }
        for (k, v) in input
            .as_object()
            .ok_or_else(|| Error::invalid("Attributes must be an object"))?
        {
            let (lo, hi) = match k.as_str() {
                "VisibilityTimeout" => (0, 43200),
                "DelaySeconds" => (0, 900),
                "MessageRetentionPeriod" => (60, 1209600),
                "ReceiveMessageWaitTimeSeconds" => (0, 20),
                "MaximumMessageSize" => (1024, 1048576),
                "RedrivePolicy" => {
                    let s = v
                        .as_str()
                        .ok_or_else(|| Error::invalid("RedrivePolicy must be JSON text"))?;
                    if s.is_empty() {
                        a.as_object_mut().unwrap().remove(k);
                        continue;
                    }
                    let pol: Value = serde_json::from_str(s)
                        .map_err(|_| Error::invalid("Invalid RedrivePolicy JSON"))?;
                    number(Some(&pol["maxReceiveCount"]), 0, 1, 1000, "maxReceiveCount")?;
                    let arn = text(&pol, "deadLetterTargetArn")?;
                    let target = arn.rsplit(':').next().unwrap_or("");
                    if arn != self.arn(target) || target == name {
                        return Err(Error::invalid("Invalid dead-letter target"));
                    }
                    check_queue(target)?;
                    a[k] = v.clone();
                    continue;
                }
                _ => {
                    return Err(Error::bad(
                        "InvalidAttributeName",
                        format!("Unsupported queue attribute {k}"),
                    ));
                }
            };
            a[k] = json!(number(Some(v), 0, lo, hi, k)?.to_string());
        }
        Ok(())
    }
}

pub(crate) fn attr(a: &Value, k: &str) -> i64 {
    a[k].as_str().and_then(|s| s.parse().ok()).unwrap_or(0)
}
fn message_size(p: &Value) -> usize {
    p["MessageBody"].as_str().map_or(0, str::len)
        + p["MessageAttributes"].as_object().map_or(0, |m| {
            m.iter()
                .map(|(k, v)| {
                    k.len()
                        + v["DataType"].as_str().unwrap_or("").len()
                        + v["StringValue"].as_str().map_or_else(
                            || {
                                v["BinaryValue"].as_str().map_or(0, |b| {
                                    (b.len() * 3 / 4).saturating_sub(
                                        b.bytes().rev().take_while(|b| *b == b'=').count(),
                                    )
                                })
                            },
                            str::len,
                        )
                })
                .sum()
        })
}
pub(crate) fn queue_name<'a>(op: &str, p: &'a Value) -> Result<&'a str> {
    let name = match op {
        "CreateQueue" | "GetQueueUrl" => text(p, "QueueName")?,
        _ => text(p, "QueueUrl")?.rsplit('/').next().unwrap_or(""),
    };
    if name.is_empty()
        || name.len() > 80
        || !name
            .bytes()
            .all(|x| x.is_ascii_alphanumeric() || x == b'-' || x == b'_')
    {
        return Err(Error::invalid("Expected a Standard queue name"));
    }
    Ok(name)
}

pub(crate) fn batch_entries<'a>(op: &str, p: &'a Value) -> Result<&'a Vec<Value>> {
    let entries = p["Entries"]
        .as_array()
        .ok_or_else(|| Error::invalid("Expected Entries"))?;
    if entries.is_empty() || entries.len() > 10 {
        return Err(Error::invalid("Batch size must be 1..10"));
    }
    if op == "SendMessageBatch" && entries.iter().map(message_size).sum::<usize>() > 1_048_576 {
        return Err(Error::bad(
            "BatchRequestTooLong",
            "Combined batch payload exceeds 1 MiB",
        ));
    }
    let mut ids = std::collections::HashSet::new();
    for e in entries {
        let id = text(e, "Id")?;
        if id.is_empty()
            || id.len() > 80
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            || !ids.insert(id)
        {
            return Err(Error::invalid("Invalid or repeated batch Id"));
        }
    }
    Ok(entries)
}

// Preserve the stored JSON field names and order used by both engines.
#[derive(serde::Serialize)]
pub(crate) struct PayloadRef<'a> {
    attrs: &'a Value,
    body: &'a str,
    pub digest: String,
}

#[derive(serde::Deserialize)]
pub(crate) struct StoredPayload {
    attrs: Option<serde_json::Map<String, Value>>,
    body: String,
    digest: String,
}

pub(crate) struct PreparedSend {
    pub bytes: Vec<u8>,
    pub digest: String,
    pub attribute_digest: Option<String>,
    size: usize,
}

pub(crate) struct Delivery {
    pub payload: StoredPayload,
    pub id: String,
    pub receipt: String,
    pub sent: i64,
    pub count: i64,
    pub first: i64,
}

#[derive(Default)]
pub(crate) struct Work {
    sends: std::collections::VecDeque<Result<PreparedSend>>,
    pub deliveries: Vec<Delivery>,
}

impl Work {
    pub fn prepare(op: &str, p: &Value) -> Self {
        let sends = match op {
            "SendMessage" => [prepare_message(p)].into(),
            "SendMessageBatch" => p["Entries"]
                .as_array()
                .filter(|e| e.len() <= 10)
                .into_iter()
                .flatten()
                .map(prepare_message)
                .collect(),
            _ => Default::default(),
        };
        Self {
            sends,
            deliveries: Vec::new(),
        }
    }

    // Queue settings may change between preparation and the writer transaction.
    pub fn take_send(&mut self, p: &Value, a: &Value) -> Result<(PreparedSend, i64)> {
        let send = self
            .sends
            .pop_front()
            .expect("prepared send for each entry")?;
        if send.size > attr(a, "MaximumMessageSize") as usize {
            return Err(Error::invalid("Message exceeds MaximumMessageSize"));
        }
        let delay = number(
            p.get("DelaySeconds"),
            attr(a, "DelaySeconds"),
            0,
            900,
            "DelaySeconds",
        )?;
        Ok((send, delay))
    }

    pub fn finish(self, p: &Value, mut response: Value) -> Result<Value> {
        if !self.deliveries.is_empty() {
            let messages = self
                .deliveries
                .into_iter()
                .map(|d| delivery(p, d.payload, &d.id, &d.receipt, d.sent, d.count, d.first))
                .collect::<Result<Vec<_>>>()?;
            response["Messages"] = Value::Array(messages);
        }
        Ok(response)
    }
}

fn prepare_message(p: &Value) -> Result<PreparedSend> {
    if [
        "MessageGroupId",
        "MessageDeduplicationId",
        "MessageSystemAttributes",
    ]
    .iter()
    .any(|key| p.get(key).is_some())
    {
        return Err(Error::bad(
            "UnsupportedOperation",
            "FIFO, fair-queue group IDs and system attributes are unsupported",
        ));
    }
    let body = text(p, "MessageBody")?;
    if body.is_empty()
        || body.chars().any(|c| {
            !(matches!(c, '\t' | '\n' | '\r')
                || matches!(c as u32,0x20..=0xd7ff|0xe000..=0xfffd|0x10000..=0x10ffff))
        })
    {
        return Err(Error::invalid("Invalid message contents"));
    }
    let digest = md5hex(body.as_bytes());
    let attrs = &p["MessageAttributes"];
    let ad = attr_digest(attrs)?;
    let size = message_size(p);
    let payload = PayloadRef {
        body,
        digest,
        attrs,
    };
    let bytes = serde_json::to_vec(&payload).map_err(Error::internal)?;
    Ok(PreparedSend {
        bytes,
        digest: payload.digest,
        attribute_digest: ad,
        size,
    })
}

pub(crate) fn delivery(
    p: &Value,
    payload: StoredPayload,
    id: &str,
    receipt: &str,
    sent: i64,
    count: i64,
    first: i64,
) -> Result<Value> {
    let mut msg = json!({"MessageId":id,"ReceiptHandle":receipt});
    msg["Body"] = Value::String(payload.body);
    msg["MD5OfBody"] = Value::String(payload.digest);
    let attr_names = p["MessageAttributeNames"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    if let Some(mut attrs) = payload.attrs {
        attrs.retain(|k, _| {
            attr_names.iter().filter_map(Value::as_str).any(|n| {
                n == "All"
                    || n == ".*"
                    || n == k
                    || n.strip_suffix('*')
                        .is_some_and(|pre| pre.ends_with('.') && k.starts_with(pre))
            })
        });
        if !attrs.is_empty() {
            let v = Value::Object(attrs);
            msg["MD5OfMessageAttributes"] = json!(attr_digest(&v)?);
            msg["MessageAttributes"] = v;
        }
    }
    if p.get("MessageSystemAttributeNames")
        .or_else(|| p.get("AttributeNames"))
        .and_then(Value::as_array)
        .is_none_or(Vec::is_empty)
    {
        return Ok(msg);
    }
    let mut sys = json!({"SentTimestamp":sent.to_string(),"ApproximateReceiveCount":count.to_string(),"ApproximateFirstReceiveTimestamp":first.to_string()});
    let names = p
        .get("MessageSystemAttributeNames")
        .or_else(|| p.get("AttributeNames"))
        .and_then(Value::as_array);
    sys.as_object_mut()
        .unwrap()
        .retain(|k, _| names.is_some_and(|n| n.iter().any(|v| v == "All" || v == k)));
    if sys.as_object().is_some_and(|o| !o.is_empty()) {
        msg["Attributes"] = sys;
    }
    Ok(msg)
}

pub fn defaults() -> Value {
    json!({"VisibilityTimeout":"30","DelaySeconds":"0","MessageRetentionPeriod":"345600","ReceiveMessageWaitTimeSeconds":"0","MaximumMessageSize":"1048576"})
}
pub fn number(v: Option<&Value>, default: i64, min: i64, max: i64, name: &str) -> Result<i64> {
    let n = match v {
        None => default,
        Some(v) => v
            .as_i64()
            .or_else(|| v.as_str()?.parse().ok())
            .ok_or_else(|| Error::invalid(format!("Invalid {name}")))?,
    };
    if !(min..=max).contains(&n) {
        return Err(Error::invalid(format!("{name} outside {min}..{max}")));
    }
    Ok(n)
}
pub fn text<'a>(p: &'a Value, k: &str) -> Result<&'a str> {
    p[k].as_str()
        .ok_or_else(|| Error::bad("MissingParameter", format!("Missing {k}")))
}

#[cfg(test)]
mod payload_tests {
    use super::*;

    #[test]
    fn prepared_entries_use_current_queue_settings_and_keep_error_positions() {
        let request = json!({"Entries":[{"MessageBody":"too long"},{},{"MessageBody":"ok"}]});
        let mut work = Work::prepare("SendMessageBatch", &request);
        let current = json!({"MaximumMessageSize":"5","DelaySeconds":"7"});
        let entries = request["Entries"].as_array().unwrap();
        assert!(work.take_send(&entries[0], &current).is_err());
        assert!(work.take_send(&entries[1], &current).is_err());
        let (payload, delay) = work.take_send(&entries[2], &current).unwrap();
        assert_eq!(payload.digest, md5hex(b"ok"));
        assert_eq!(delay, 7);
    }

    #[test]
    fn stored_messages_round_trip_with_the_existing_layout_and_filtered_checksums() {
        let body = "hello 🌍\n";
        let digest = md5hex(body.as_bytes());
        let attrs = json!({
            "user.id":{"DataType":"Number","StringValue":"42"},
            "username":{"DataType":"String","StringValue":"x"}
        });
        let request = json!({"MessageBody":body, "MessageAttributes":attrs});
        let new = prepare_message(&request).unwrap();
        let existing = json!({"attrs":attrs, "body":body, "digest":digest});
        let bytes = serde_json::to_vec(&existing).unwrap();
        assert_eq!(new.bytes, bytes);

        let stored = serde_json::from_slice(&bytes).unwrap();
        let selectors = json!({"MessageAttributeNames":["user.*"]});
        let received = delivery(&selectors, stored, "id", "receipt", 1, 1, 1).unwrap();
        let expected = json!({"user.id":attrs["user.id"]});
        assert_eq!(received["Body"], body);
        assert_eq!(received["MD5OfBody"], digest);
        assert_eq!(received["MessageAttributes"], expected);
        assert_eq!(
            received["MD5OfMessageAttributes"],
            attr_digest(&expected).unwrap().unwrap()
        );
    }
}
