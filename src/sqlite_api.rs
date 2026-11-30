use crate::{
    api::{
        self, Context, attr, batch_entries, defaults, delivery, number, prepare_message,
        queue_name, text,
    },
    db::queue,
    error::{Error, Result},
    segments::Segments,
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
    fair_group: Option<String>,
}

impl Context {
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
        if matches!(
            op,
            "StartMessageMoveTask" | "ListMessageMoveTasks" | "CancelMessageMoveTask"
        ) {
            return Err(Error::bad(
                "UnsupportedOperation",
                "Dead-letter replay requires the journal engine",
            ));
        }
        let name = queue_name(op, p)?;
        if name.ends_with(".fifo") {
            return Err(Error::bad(
                "UnsupportedOperation",
                "FIFO queues require the journal engine",
            ));
        }
        if op == "CreateQueue" {
            let mut attrs = defaults();
            self.apply_attrs(&mut attrs, &p["Attributes"], name, |n| {
                queue(c, n).map(|_| ())
            })?;
            if let Some(tags) = p.get("tags") {
                api::put_tags(&mut attrs, tags)?;
            }
            c.execute(
                "INSERT OR IGNORE INTO queues(name,attrs) VALUES(?,?)",
                params![name, attrs.to_string()],
            )?;
            let (_, saved) = queue(c, name)?;
            if !api::same_queue_attributes(&saved, &attrs, p.get("tags").is_some()) {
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
                        "DELETE FROM messages WHERE q=?1 AND (expires<=?2 OR sent+?3<=?2)",
                        params![q, now, retention * 1000],
                    )?;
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
            "ListQueueTags" => Ok(api::tags_response(&a)),
            "TagQueue" | "UntagQueue" => {
                if op == "TagQueue" {
                    api::put_tags(&mut a, &p["Tags"])?;
                } else {
                    api::remove_tags(&mut a, &p["TagKeys"])?;
                }
                c.execute(
                    "UPDATE queues SET attrs=? WHERE id=?",
                    params![a.to_string(), q],
                )?;
                Ok(json!({}))
            }
            "GetQueueAttributes" => {
                a.as_object_mut().unwrap().remove(api::TAG_METADATA);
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
        let ids = ready_messages(c, q, now, limit)?;
        let mut moved = false;
        for seq in ids {
            let StoredMessage {id,sent,deliveries:n,first,body:blob,segment:seg,offset:pos,length:len,fair_group} =
                c.prepare_cached("SELECT id,sent,deliveries,first_received,payload,seg,pos,len,fair_group FROM messages LEFT JOIN bodies USING(seq) WHERE messages.seq=?")?
                .query_row([seq], |r| Ok(StoredMessage{
                    id:r.get(0)?,sent:r.get(1)?,deliveries:r.get(2)?,first:r.get(3)?,
                    body:r.get(4)?,segment:r.get(5)?,offset:r.get(6)?,length:r.get(7)?,fair_group:r.get(8)?,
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
            let payload = serde_json::from_slice(&bytes).map_err(Error::internal)?;
            let receipt = Uuid::new_v4().to_string();
            c.prepare_cached("UPDATE messages SET receipt=?,ready=?,deliveries=deliveries+1,first_received=coalesce(first_received,?) WHERE seq=?")?.execute(params![receipt,now+vis*1000,now,seq])?;
            let mut msg = delivery(p, payload, &id, &receipt, sent, n + 1, first.unwrap_or(now))?;
            api::add_group_attribute(p, &mut msg, fair_group.as_deref());
            out.push(msg)
        }
        let empty = out.is_empty();
        let mut response = json!({});
        response["Messages"] = Value::Array(out);
        if empty && wait > 0 {
            let next: Option<i64> = c.query_row(
                "SELECT min(ready) FROM messages WHERE q=? AND expires>?",
                params![q, now],
                |r| r.get(0),
            )?;
            response["_wait"] = json!(wait);
            response["_next"] = json!(next.map(|t| (t - now).max(1)));
        }
        if !empty && vis < 20 {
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
fn ready_messages(c: &Connection, queue: i64, now: i64, limit: i64) -> Result<Vec<i64>> {
    let grouped: bool = c
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE q=?1 AND fair_group IS NOT NULL)",
        )?
        .query_row([queue], |r| r.get(0))?;
    let noisy = if grouped {
        c.prepare_cached(
            "WITH inflight AS MATERIALIZED (
            SELECT fair_group,count(*) AS leases FROM messages INDEXED BY active_leases
            WHERE q=?1 AND ready>?2 AND expires>?2 AND receipt IS NOT NULL GROUP BY fair_group
        )
        SELECT fair_group,leases FROM inflight WHERE fair_group IS NOT NULL
            AND leases>=30 AND leases*10>(SELECT sum(leases) FROM inflight)",
        )?
        .query_map(params![queue, now], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<std::collections::HashMap<_, _>>>()?
    } else {
        std::collections::HashMap::new()
    };
    if noisy.is_empty() {
        return Ok(c
            .prepare_cached(
                "SELECT seq FROM messages
            WHERE q=?1 AND ready<=?2 AND expires>?2 ORDER BY ready,seq LIMIT ?3",
            )?
            .query_map(params![queue, now, limit], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?);
    }

    // Seek once per tenant rather than sorting the whole backlog. Take at
    // most a receive batch from each partition, then merge those small heads.
    let mut tenant_keys = c.prepare_cached(
        "WITH RECURSIVE tenants(name) AS (
        SELECT min(fair_group) FROM messages WHERE q=?1 AND fair_group IS NOT NULL
        UNION ALL
        SELECT (SELECT min(fair_group) FROM messages WHERE q=?1 AND fair_group>tenants.name)
        FROM tenants WHERE name IS NOT NULL
    ) SELECT name FROM tenants WHERE name IS NOT NULL",
    )?;
    let groups = tenant_keys.query_map([queue], |r| r.get::<_, String>(0))?;
    let mut stmt = c.prepare_cached(
        "SELECT ready,seq FROM messages
        WHERE q=?1 AND fair_group IS ?2 AND ready<=?3 AND expires>?3 ORDER BY ready,seq LIMIT ?4",
    )?;
    let mut heads = std::collections::BinaryHeap::with_capacity(limit as usize + 1);
    for group in std::iter::once(Ok(None)).chain(groups.map(|r| r.map(Some))) {
        let group = group?;
        let weight = group
            .as_ref()
            .and_then(|name| noisy.get(name))
            .copied()
            .unwrap_or(0);
        let mut rows = stmt.query(params![queue, group, now, limit])?;
        while let Some(row) = rows.next()? {
            heads.push((weight, row.get::<_, i64>(0)?, row.get::<_, i64>(1)?));
            if heads.len() > limit as usize {
                heads.pop();
            }
        }
    }
    Ok(heads
        .into_sorted_vec()
        .into_iter()
        .map(|(_, _, seq)| seq)
        .collect())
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
        let group = api::fair_group(p, a)?;
        let (payload, ad, delay) = prepare_message(p, a)?;
        let digest = &payload.digest;
        let data = serde_json::to_vec(&payload).map_err(Error::internal)?;
        let id = Uuid::new_v4().to_string();
        let ready = now + 1000 * delay;
        let expires = now + 1000 * attr(a, "MessageRetentionPeriod");
        if let Some(s) = s {
            let (seg, pos, len) = s.append(&data)?;
            c.prepare_cached(
                "INSERT INTO messages(id,q,sent,ready,expires,seg,pos,len,fair_group) VALUES(?,?,?,?,?,?,?,?,?)",
            )?
            .execute(params![id, q, now, ready, expires, seg, pos, len, group])?;
        } else {
            c.prepare_cached(
                "INSERT INTO messages(id,q,sent,ready,expires,fair_group) VALUES(?,?,?,?,?,?)",
            )?
            .execute(params![id, q, now, ready, expires, group])?;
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
