use crate::{
    db::{defaults, number, queue, text},
    error::{Error, Result},
    payload::{Segments, attr_digest, md5hex},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use uuid::Uuid;

struct StoredMessage {
    id: String,
    sent: i64,
    deliveries: i64,
    first: Option<i64>,
    body: Option<Vec<u8>>,
    segment: Option<i64>,
    offset: Option<u64>,
    length: Option<u32>,
}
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
    pub fn run(
        &self,
        c: &Connection,
        s: &mut Option<Segments>,
        op: &str,
        p: &Value,
        now: i64,
    ) -> Result<Value> {
        if op == "ListQueues" {
            let prefix = p["QueueNamePrefix"].as_str().unwrap_or("");
            let max = number(p.get("MaxResults"), 1000, 1, 1000, "MaxResults")?;
            let after = p["NextToken"].as_str().unwrap_or("");
            let names=c.prepare_cached("SELECT name FROM queues WHERE substr(name,1,length(?1))=?1 AND name>?2 ORDER BY name LIMIT ?3")?.query_map(params![prefix,after,max+1],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let mut out = json!({"QueueUrls":names.iter().take(max as usize).map(|n|self.url(n)).collect::<Vec<_>>()});
            if names.len() > max as usize {
                out["NextToken"] = json!(names[max as usize - 1])
            }
            return Ok(out);
        }
        let name = queue_name(op, p)?;
        if op == "CreateQueue" {
            if p.get("tags").is_some() {
                return Err(Error::invalid("Queue tags unsupported"));
            }
            let mut attrs = defaults();
            self.apply_attrs(&mut attrs, &p["Attributes"], name, |n| {
                queue(c, n).map(|_| ())
            })?;
            c.execute(
                "INSERT OR IGNORE INTO queues(name,attrs) VALUES(?,?)",
                params![name, attrs.to_string()],
            )?;
            let (_, saved) = queue(c, name)?;
            if saved != attrs {
                return Err(Error::bad(
                    "QueueAlreadyExists",
                    "Queue exists with different attributes",
                ));
            }
            return Ok(json!({"QueueUrl":self.url(name)}));
        }
        let (q, mut a) = queue(c, name)?;
        match op {
            "GetQueueUrl" => Ok(json!({"QueueUrl":self.url(name)})),
            "DeleteQueue" => {
                c.execute("DELETE FROM queues WHERE id=?", [q])?;
                Ok(json!({}))
            }
            "PurgeQueue" => {
                c.execute("DELETE FROM messages WHERE q=?", [q])?;
                Ok(json!({}))
            }
            "SetQueueAttributes" => {
                let old_retention = attr(&a, "MessageRetentionPeriod");
                self.apply_attrs(&mut a, &p["Attributes"], name, |n| queue(c, n).map(|_| ()))?;
                let retention = attr(&a, "MessageRetentionPeriod");
                if retention != old_retention {
                    c.execute(
                        "UPDATE messages SET expires=sent+? WHERE q=?",
                        params![retention * 1000, q],
                    )?;
                }
                c.execute(
                    "UPDATE queues SET attrs=? WHERE id=?",
                    params![a.to_string(), q],
                )?;
                Ok(json!({}))
            }
            "GetQueueAttributes" => {
                a["QueueArn"] = json!(self.arn(name));
                let names = p["AttributeNames"].as_array().cloned().unwrap_or_default();
                if names
                    .iter()
                    .any(|x| x == "All" || x.as_str().is_some_and(|n| n.starts_with("Approximate")))
                {
                    let (ready,leased,delayed):(i64,i64,i64)=c.query_row("SELECT count(*) FILTER(WHERE ready<=?2),count(*) FILTER(WHERE ready>?2 AND receipt IS NOT NULL),count(*) FILTER(WHERE ready>?2 AND receipt IS NULL) FROM messages WHERE q=?1 AND expires>?2",params![q,now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                    for (k, n) in [
                        ("ApproximateNumberOfMessages", ready),
                        ("ApproximateNumberOfMessagesNotVisible", leased),
                        ("ApproximateNumberOfMessagesDelayed", delayed),
                    ] {
                        a[k] = json!(n.to_string())
                    }
                }
                if !names.iter().any(|n| n == "All") {
                    a.as_object_mut()
                        .unwrap()
                        .retain(|k, _| names.iter().any(|v| v == k));
                }
                Ok(json!({"Attributes":a}))
            }
            "ReceiveMessage" => self.receive(c, s, p, q, &a, now),
            "SendMessage" | "DeleteMessage" | "ChangeMessageVisibility" => {
                single(c, s, op, p, q, &a, now)
            }
            "SendMessageBatch" | "DeleteMessageBatch" | "ChangeMessageVisibilityBatch" => {
                let entries = batch_entries(op, p)?;
                let mut ok = vec![];
                let mut failed = vec![];
                for e in entries {
                    match single(c, s, op.trim_end_matches("Batch"), e, q, &a, now) {
                        Ok(mut entry) => {
                            entry["Id"] = e["Id"].clone();
                            ok.push(entry);
                        }
                        Err(err) if err.status == 400 => {
                            failed.push(json!({"Id":e["Id"],"Code":err.code,"Message":err.message,"SenderFault":true}));
                        }
                        Err(err) => return Err(err),
                    }
                }
                Ok(json!({"Successful":ok,"Failed":failed}))
            }
            _ => Err(Error::bad(
                "UnsupportedOperation",
                "Unsupported SQS operation",
            )),
        }
    }
    fn receive(
        &self,
        c: &Connection,
        s: &Option<Segments>,
        p: &Value,
        q: i64,
        a: &Value,
        now: i64,
    ) -> Result<Value> {
        let limit = number(
            p.get("MaxNumberOfMessages"),
            1,
            1,
            10,
            "MaxNumberOfMessages",
        )?;
        let vis = number(
            p.get("VisibilityTimeout"),
            attr(a, "VisibilityTimeout"),
            0,
            43200,
            "VisibilityTimeout",
        )?;
        let wait = number(
            p.get("WaitTimeSeconds"),
            attr(a, "ReceiveMessageWaitTimeSeconds"),
            0,
            20,
            "WaitTimeSeconds",
        )?;
        let policy = a["RedrivePolicy"]
            .as_str()
            .map(serde_json::from_str::<Value>)
            .transpose()
            .map_err(Error::internal)?;
        let mut out = vec![];
        let ids=c.prepare_cached("SELECT seq FROM messages WHERE q=?1 AND ready<=?2 AND expires>?2 ORDER BY ready,seq LIMIT ?3")?.query_map(params![q,now,limit],|r|r.get::<_,i64>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut moved = false;
        for seq in ids {
            let StoredMessage {id,sent,deliveries:n,first,body:blob,segment:seg,offset:pos,length:len} =
                c.prepare_cached("SELECT id,sent,deliveries,first_received,payload,seg,pos,len FROM messages LEFT JOIN bodies USING(seq) WHERE messages.seq=?")?
                .query_row([seq], |r| Ok(StoredMessage{
                    id:r.get(0)?,sent:r.get(1)?,deliveries:r.get(2)?,first:r.get(3)?,
                    body:r.get(4)?,segment:r.get(5)?,offset:r.get(6)?,length:r.get(7)?,
                }))?;
            if let Some(pol) = &policy
                && n >= number(pol.get("maxReceiveCount"), 1, 1, 1000, "maxReceiveCount")?
            {
                let target = text(pol, "deadLetterTargetArn")?
                    .rsplit(':')
                    .next()
                    .unwrap_or("");
                if let Ok((dest, da)) = queue(c, target) {
                    c.execute("UPDATE messages SET q=?,ready=?,expires=?,deliveries=0,receipt=NULL,first_received=NULL WHERE seq=?",params![dest,now,sent+1000*attr(&da,"MessageRetentionPeriod"),seq])?;
                    moved = true;
                    continue;
                }
            }
            let bytes = match blob {
                Some(b) => b,
                None => s
                    .as_ref()
                    .ok_or_else(|| Error::internal("missing segment engine"))?
                    .read(
                        seg.ok_or_else(|| Error::internal("missing segment"))?,
                        pos.unwrap_or(0),
                        len.unwrap_or(0),
                    )?,
            };
            let payload: Value = serde_json::from_slice(&bytes).map_err(Error::internal)?;
            let receipt = Uuid::new_v4().to_string();
            c.prepare_cached("UPDATE messages SET receipt=?,ready=?,deliveries=deliveries+1,first_received=coalesce(first_received,?) WHERE seq=?")?.execute(params![receipt,now+vis*1000,now,seq])?;
            let msg = delivery(
                p,
                &payload,
                &id,
                &receipt,
                sent,
                n + 1,
                first.unwrap_or(now),
            )?;
            out.push(msg)
        }
        let mut response = json!({"Messages":out});
        if out.is_empty() && wait > 0 {
            let next: Option<i64> = c.query_row(
                "SELECT min(ready) FROM messages WHERE q=? AND expires>?",
                params![q, now],
                |r| r.get(0),
            )?;
            response["_wait"] = json!(wait);
            response["_next"] = json!(next.map(|t| (t - now).max(1)));
        }
        if !out.is_empty() && vis < 20 {
            // A worker already parked on an empty queue may otherwise sleep
            // through this lease expiry. SQS caps a long poll at 20 seconds.
            response["_recheck"] = json!(true);
        }
        if moved {
            response["_notify"] = json!(true)
        }
        Ok(response)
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
fn single(
    c: &Connection,
    s: &mut Option<Segments>,
    op: &str,
    p: &Value,
    q: i64,
    a: &Value,
    now: i64,
) -> Result<Value> {
    if op == "SendMessage" {
        let (payload, ad, delay) = prepare_message(p, a)?;
        let digest = &payload["digest"];
        let data = serde_json::to_vec(&payload).map_err(Error::internal)?;
        let id = Uuid::new_v4().to_string();
        let ready = now + 1000 * delay;
        let expires = now + 1000 * attr(a, "MessageRetentionPeriod");
        if let Some(s) = s {
            let (seg, pos, len) = s.append(&data)?;
            c.prepare_cached(
                "INSERT INTO messages(id,q,sent,ready,expires,seg,pos,len) VALUES(?,?,?,?,?,?,?,?)",
            )?
            .execute(params![id, q, now, ready, expires, seg, pos, len])?;
        } else {
            c.prepare_cached("INSERT INTO messages(id,q,sent,ready,expires) VALUES(?,?,?,?,?)")?
                .execute(params![id, q, now, ready, expires])?;
            c.prepare_cached("INSERT INTO bodies(seq,payload) VALUES(?,?)")?
                .execute(params![c.last_insert_rowid(), data])?;
        }
        let mut out = json!({"MessageId":id,"MD5OfMessageBody":digest});
        if let Some(ad) = ad {
            out["MD5OfMessageAttributes"] = json!(ad)
        }
        return Ok(out);
    }
    let handle = text(p, "ReceiptHandle")?;
    let seq: Option<i64> = c
        .prepare_cached(
            // The range on ready can otherwise win the query planner's cost
            // estimate and scan every held lease for a single acknowledgement.
            "SELECT seq FROM messages INDEXED BY receipts WHERE q=? AND receipt=? AND ready>? AND expires>?",
        )?
        .query_row(params![q, handle, now, now], |r| r.get(0))
        .optional()?;
    if op == "DeleteMessage" {
        if let Some(seq) = seq {
            c.execute("DELETE FROM messages WHERE seq=?", [seq])?;
        }
        return Ok(json!({}));
    }
    let vis = number(
        Some(&p["VisibilityTimeout"]),
        0,
        0,
        43200,
        "VisibilityTimeout",
    )?;
    let seq =
        seq.ok_or_else(|| Error::bad("ReceiptHandleIsInvalid", "Receipt is no longer active"))?;
    c.execute(
        "UPDATE messages SET ready=? WHERE seq=?",
        params![now + 1000 * vis, seq],
    )?;
    Ok(json!({}))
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

pub(crate) fn prepare_message(p: &Value, a: &Value) -> Result<(Value, Option<String>, i64)> {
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
        json!({"body":body,"digest":digest,"attrs":attrs}),
        ad,
        delay,
    ))
}

pub(crate) fn delivery(
    p: &Value,
    payload: &Value,
    id: &str,
    receipt: &str,
    sent: i64,
    count: i64,
    first: i64,
) -> Result<Value> {
    let mut msg = json!({"MessageId":id,"ReceiptHandle":receipt,"Body":payload["body"],"MD5OfBody":payload["digest"]});
    let attr_names = p["MessageAttributeNames"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if let Some(mut attrs) = payload["attrs"].as_object().cloned() {
        attrs.retain(|k, _| {
            attr_names.iter().filter_map(Value::as_str).any(|n| {
                n == "All"
                    || n == ".*"
                    || n == k
                    || n.strip_suffix(".*")
                        .is_some_and(|pre| k.starts_with(&format!("{pre}.")))
            })
        });
        if !attrs.is_empty() {
            let v = Value::Object(attrs);
            msg["MD5OfMessageAttributes"] = json!(attr_digest(&v)?);
            msg["MessageAttributes"] = v;
        }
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
