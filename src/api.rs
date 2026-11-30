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

pub(crate) fn is_fifo(attrs: &Value) -> bool {
    attrs["FifoQueue"] == "true"
}

pub(crate) fn fifo_token<'a>(p: &'a Value, key: &str) -> Result<&'a str> {
    let token = text(p, key)?;
    if token.is_empty() || token.len() > 128 || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(Error::invalid(format!("Invalid {key}")));
    }
    Ok(token)
}

pub(crate) fn wants_attribute(p: &Value, name: &str) -> bool {
    p.get("MessageSystemAttributeNames")
        .or_else(|| p.get("AttributeNames"))
        .and_then(Value::as_array)
        .is_some_and(|attrs| attrs.iter().any(|v| v == "All" || v == name))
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
    let stem = name.strip_suffix(".fifo").unwrap_or(name);
    if stem.is_empty()
        || name.len() > 80
        || !stem
            .bytes()
            .all(|x| x.is_ascii_alphanumeric() || x == b'-' || x == b'_')
    {
        return Err(Error::invalid("Invalid queue name"));
    }
    Ok(name)
}

fn batch_entries<'a>(op: &str, p: &'a Value) -> Result<&'a Vec<Value>> {
    let entries = p["Entries"]
        .as_array()
        .ok_or_else(|| Error::invalid("Expected Entries"))?;
    if entries.is_empty() {
        return Err(Error::bad(
            "EmptyBatchRequest",
            format!("There should be at least one {op}RequestEntry in the request."),
        ));
    }
    if entries.len() > 10 {
        return Err(Error::bad(
            "TooManyEntriesInBatchRequest",
            format!(
                "Maximum number of entries per request are 10. You have sent {}.",
                entries.len()
            ),
        ));
    }
    if op == "SendMessageBatch" {
        const MAX_BATCH_BYTES: usize = 1_048_576;
        let size = entries.iter().map(message_size).sum::<usize>();
        if size > MAX_BATCH_BYTES {
            return Err(Error::bad(
                "BatchRequestTooLong",
                format!(
                    "Batch requests cannot be longer than {MAX_BATCH_BYTES} bytes. You have sent {size} bytes."
                ),
            ));
        }
    }
    let mut ids = std::collections::HashSet::new();
    for e in entries {
        let id = e["Id"].as_str().unwrap_or_default();
        if id.is_empty()
            || id.len() > 80
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(Error::bad(
                "InvalidBatchEntryId",
                "A batch entry id can only contain alphanumeric characters, hyphens and underscores. It can be at most 80 letters long.",
            ));
        }
        if !ids.insert(id) {
            return Err(Error::bad(
                "BatchEntryIdsNotDistinct",
                format!("Id {id} repeated."),
            ));
        }
    }
    Ok(entries)
}

pub(crate) fn run_batch(
    op: &str,
    request: &Value,
    reject_empty_fifo_batch: bool,
    mut apply: impl FnMut(&str, &Value) -> Result<Value>,
) -> Result<Value> {
    let entries = batch_entries(op, request)?;
    let sending = op == "SendMessageBatch";
    if reject_empty_fifo_batch
        && sending
        && let Some(index) = entries.iter().position(empty_batch_body)
    {
        return Err(Error::invalid(empty_batch_body_message(index)));
    }
    let mut successful = Vec::new();
    let mut failed = Vec::new();
    let single = op.trim_end_matches("Batch");
    for (index, entry) in entries.iter().enumerate() {
        let result = if sending && empty_batch_body(entry) {
            Err(Error::bad("EmptyValue", empty_batch_body_message(index)))
        } else {
            apply(single, entry)
        };
        match result {
            Ok(mut value) => {
                value["Id"] = entry["Id"].clone();
                successful.push(value);
            }
            Err(error) if error.status == 400 => failed.push(json!({
                "Id": entry["Id"], "Code": error.code, "Message": error.message, "SenderFault": true
            })),
            Err(error) => return Err(error),
        }
    }
    Ok(json!({"Successful": successful, "Failed": failed}))
}

fn empty_batch_body(entry: &Value) -> bool {
    entry["MessageBody"].is_null() || entry["MessageBody"] == ""
}

fn empty_batch_body_message(index: usize) -> String {
    format!(
        "No Value Found for SendMessageBatchRequestEntry.{}.MessageBody.",
        index + 1
    )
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

pub(crate) fn prepare_message<'a>(
    p: &'a Value,
    a: &Value,
) -> Result<(PayloadRef<'a>, Option<String>, i64)> {
    if p.get("MessageSystemAttributes").is_some()
        || (!is_fifo(a) && p.get("MessageDeduplicationId").is_some())
    {
        return Err(Error::bad(
            "UnsupportedOperation",
            "Standard queue deduplication IDs and message system attributes are unsupported",
        ));
    }
    if is_fifo(a) && p.get("DelaySeconds").is_some() {
        return Err(Error::invalid("FIFO queues use the queue-level delay"));
    }
    let body = text(p, "MessageBody")?;
    if body.is_empty() {
        return Err(Error::invalid("Invalid message contents"));
    }
    if let Some(c) = body.chars().find(|&c| {
        !(matches!(c, '\t' | '\n' | '\r')
            || matches!(c as u32, 0x20..=0xd7ff | 0xe000..=0xfffd | 0x10000..=0x10ffff))
    }) {
        return Err(Error::bad(
            "InvalidMessageContents",
            format!(
                "Invalid binary character '#x{:X}' was found in the message body, the set of allowed characters is #x9 | #xA | #xD | [#x20-#xD7FF] | [#xE000-#xFFFD] | [#x10000-#x10FFFF].",
                c as u32
            ),
        ));
    }
    let digest = md5hex(body.as_bytes());
    let attrs = &p["MessageAttributes"];
    let ad = attr_digest(attrs)?;
    let size = message_size(p);
    if size > attr(a, "MaximumMessageSize") as usize {
        return Err(Error::invalid("Message exceeds MaximumMessageSize"));
    }
    let delay = number(
        p.get("DelaySeconds"),
        attr(a, "DelaySeconds"),
        0,
        900,
        "DelaySeconds",
    )?;
    Ok((
        PayloadRef {
            body,
            digest,
            attrs,
        },
        ad,
        delay,
    ))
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

// Queue tags share the same durable metadata transaction as queue attributes.
pub(crate) const TAG_METADATA: &str = "_tags";

fn tags(attrs: &Value) -> serde_json::Map<String, Value> {
    attrs[TAG_METADATA].as_object().cloned().unwrap_or_default()
}

pub(crate) fn tags_response(attrs: &Value) -> Value {
    match attrs.get(TAG_METADATA) {
        Some(tags) => json!({"Tags":tags}),
        None => json!({}),
    }
}

pub(crate) fn same_queue_attributes(saved: &Value, requested: &Value, tags_supplied: bool) -> bool {
    if tags_supplied {
        return saved == requested;
    }
    saved.as_object().is_some_and(|saved| {
        let fields = saved.iter().filter(|(key, _)| *key != TAG_METADATA);
        requested
            .as_object()
            .is_some_and(|request| request.iter().eq(fields))
    })
}

pub(crate) fn put_tags(attrs: &mut Value, incoming: &Value) -> Result<()> {
    let mut tags = tags(attrs);
    let incoming = incoming
        .as_object()
        .ok_or_else(|| Error::invalid("Expected Tags object"))?;
    for (key, value) in incoming {
        let valid = |text: &str, max| {
            text.chars().count() <= max
                && text
                    .chars()
                    .all(|c| c.is_alphanumeric() || c.is_whitespace() || "_ .:/=+-@".contains(c))
        };
        if key.is_empty()
            || key.to_ascii_lowercase().starts_with("aws:")
            || !valid(key, 128)
            || !value.as_str().is_some_and(|value| {
                valid(value, 256) && !value.to_ascii_lowercase().starts_with("aws:")
            })
        {
            return Err(Error::invalid("Invalid queue tag"));
        }
        tags.insert(key.clone(), value.clone());
    }
    if tags.len() > 50 {
        return Err(Error::invalid("A queue can have at most 50 tags"));
    }
    set_tags(attrs, tags);
    Ok(())
}

fn set_tags(attrs: &mut Value, tags: serde_json::Map<String, Value>) {
    if tags.is_empty() {
        attrs
            .as_object_mut()
            .expect("queue attributes")
            .remove(TAG_METADATA);
    } else {
        attrs[TAG_METADATA] = Value::Object(tags);
    }
}

pub(crate) fn remove_tags(attrs: &mut Value, keys: &Value) -> Result<()> {
    let mut tags = tags(attrs);
    let keys = keys
        .as_array()
        .filter(|keys| !keys.is_empty() && keys.len() <= 50)
        .ok_or_else(|| Error::invalid("Expected 1 to 50 TagKeys"))?;
    for key in keys {
        tags.remove(
            key.as_str()
                .filter(|key| !key.is_empty() && key.chars().count() <= 128)
                .ok_or_else(|| Error::invalid("Invalid tag key"))?,
        );
    }
    set_tags(attrs, tags);
    Ok(())
}

pub(crate) fn fair_group<'a>(p: &'a Value, attrs: &Value) -> Result<Option<&'a str>> {
    if is_fifo(attrs) || p.get("MessageGroupId").is_none() {
        Ok(None)
    } else {
        fifo_token(p, "MessageGroupId").map(Some)
    }
}

pub(crate) fn add_group_attribute(request: &Value, response: &mut Value, group: Option<&str>) {
    if let Some(group) = group
        && wants_attribute(request, "MessageGroupId")
    {
        response["Attributes"]["MessageGroupId"] = json!(group);
    }
}

#[cfg(test)]
mod payload_tests {
    use super::*;

    #[test]
    fn stored_messages_round_trip_with_the_existing_layout_and_filtered_checksums() {
        let body = "hello 🌍\n";
        let digest = md5hex(body.as_bytes());
        let attrs = json!({
            "user.id":{"DataType":"Number","StringValue":"42"},
            "username":{"DataType":"String","StringValue":"x"}
        });
        let request = json!({"MessageBody":body, "MessageAttributes":attrs});
        let (new, _, _) = prepare_message(&request, &defaults()).unwrap();
        let existing = json!({"attrs":attrs, "body":body, "digest":digest});
        let bytes = serde_json::to_vec(&existing).unwrap();
        assert_eq!(serde_json::to_vec(&new).unwrap(), bytes);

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
