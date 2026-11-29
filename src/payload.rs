use crate::error::{Error, Result};
use md5::{Digest, Md5};
use serde_json::Value;
use std::collections::BTreeMap;
pub fn md5hex(bytes: &[u8]) -> String {
    hex::encode(Md5::digest(bytes))
}
pub fn attr_digest(attrs: &Value) -> Result<Option<String>> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    if attrs.is_null() {
        return Ok(None);
    }
    let attrs = attrs
        .as_object()
        .ok_or_else(|| Error::invalid("MessageAttributes must be an object"))?;
    if attrs.len() > 10 {
        return Err(Error::invalid("At most ten message attributes"));
    }
    if attrs.is_empty() {
        return Ok(None);
    }
    let mut encoded = Vec::new();
    fn field(out: &mut Vec<u8>, v: &[u8]) {
        out.extend((v.len() as u32).to_be_bytes());
        out.extend(v);
    }
    for (k, v) in attrs.iter().collect::<BTreeMap<_, _>>() {
        let t = v["DataType"]
            .as_str()
            .ok_or_else(|| Error::invalid("Missing DataType"))?;
        field(&mut encoded, k.as_bytes());
        field(&mut encoded, t.as_bytes());
        match t.split('.').next() {
            Some("String" | "Number") => {
                encoded.push(1);
                field(
                    &mut encoded,
                    v["StringValue"]
                        .as_str()
                        .ok_or_else(|| Error::invalid("Missing StringValue"))?
                        .as_bytes(),
                );
            }
            Some("Binary") => {
                encoded.push(2);
                let b = STANDARD
                    .decode(
                        v["BinaryValue"]
                            .as_str()
                            .ok_or_else(|| Error::invalid("Missing BinaryValue"))?,
                    )
                    .map_err(|_| Error::invalid("Invalid base64 attribute"))?;
                field(&mut encoded, &b);
            }
            _ => return Err(Error::invalid("Unsupported attribute type")),
        }
    }
    Ok(Some(md5hex(&encoded)))
}
