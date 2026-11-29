use crate::error::Error;
use axum::http::{HeaderMap, Uri};
use chrono::{NaiveDateTime, Utc};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::cell::Cell;

type Hmac256 = Hmac<Sha256>;
fn keyed(key: &[u8], value: &str) -> Hmac256 {
    let mut h = Hmac256::new_from_slice(key).expect("HMAC accepts arbitrary key lengths");
    h.update(value.as_bytes());
    h
}
fn denied() -> Error {
    Error {
        code: "SignatureDoesNotMatch".into(),
        message: "Invalid or expired SigV4 request".into(),
        status: 403,
    }
}
// SDKs usually sign many requests in the same UTC second. Cache only the
// parsed public timestamp; every request still checks the current clock.
thread_local! {
    static LAST_STAMP: Cell<Option<([u8; 16], chrono::DateTime<Utc>)>> = const { Cell::new(None) };
}

fn signed_time(stamp: &str) -> Result<chrono::DateTime<Utc>, Error> {
    let bytes: Option<&[u8; 16]> = stamp.as_bytes().try_into().ok();
    LAST_STAMP.with(|slot| {
        if let Some((previous, parsed)) = slot.get()
            && bytes == Some(&previous)
        {
            return Ok(parsed);
        }
        let parsed = NaiveDateTime::parse_from_str(stamp, "%Y%m%dT%H%M%SZ")
            .map_err(|_| denied())?
            .and_utc();
        if let Some(bytes) = bytes {
            slot.set(Some((*bytes, parsed)));
        }
        Ok(parsed)
    })
}

fn hex_digest(hash: impl AsRef<[u8; 32]>) -> [u8; 64] {
    let mut encoded = [0; 64];
    hex::encode_to_slice(hash.as_ref(), &mut encoded).expect("SHA-256 hex length");
    encoded
}

pub struct Credentials {
    key: String,
    secret: String,
    region: String,
    scope_suffix: String,
    signing: std::sync::RwLock<Option<(String, Hmac256)>>,
}

impl Credentials {
    pub fn new(key: String, secret: String, region: String) -> Self {
        Self {
            key,
            secret,
            scope_suffix: format!("{region}/sqs/aws4_request"),
            region,
            signing: Default::default(),
        }
    }

    // Region and service are fixed for this credential. The date, including
    // the previously validated UTC skew, is the only changing scope element.
    fn signing_key(&self, date: &str) -> Hmac256 {
        if let Some((cached, key)) = &*self.signing.read().unwrap()
            && cached == date
        {
            return key.clone();
        }
        let date_key = keyed(format!("AWS4{}", self.secret).as_bytes(), date)
            .finalize()
            .into_bytes();
        let region_key = keyed(&date_key, &self.region).finalize().into_bytes();
        let service_key = keyed(&region_key, "sqs").finalize().into_bytes();
        let key_bytes = keyed(&service_key, "aws4_request").finalize().into_bytes();
        let key = Hmac256::new_from_slice(&key_bytes).expect("SHA-256 signing key");
        *self.signing.write().unwrap() = Some((date.to_owned(), key.clone()));
        key
    }
    pub fn verify(&self, h: &HeaderMap, uri: &Uri, body: &[u8]) -> Result<(), Error> {
        let header = |name: &str| h.get(name).and_then(|v| v.to_str().ok()).ok_or_else(denied);
        let auth = header("authorization")?
            .strip_prefix("AWS4-HMAC-SHA256 ")
            .ok_or_else(denied)?;
        let mut credential = None;
        let mut signed = None;
        let mut signature = None;
        for field in auth.split(',') {
            let (key, value) = field.trim().split_once('=').ok_or_else(denied)?;
            match key {
                "Credential" => credential = Some(value),
                "SignedHeaders" => signed = Some(value),
                "Signature" => signature = Some(value),
                _ => {}
            }
        }
        let (access, scope) = credential
            .and_then(|c| c.split_once('/'))
            .ok_or_else(denied)?;
        let (date, suffix) = scope.split_once('/').ok_or_else(denied)?;
        let stamp = header("x-amz-date")?;
        if access != self.key
            || suffix != self.scope_suffix
            || self.region.contains('/')
            || Some(date) != stamp.get(..8)
            || uri.query().is_some()
            || (Utc::now() - signed_time(stamp)?).num_seconds().abs() > 300
        {
            return Err(denied());
        }

        // Hash the canonical bytes as we visit them. Header values, path and
        // credential scope are borrowed directly from the original request.
        let signed = signed.ok_or_else(denied)?;
        let mut canonical = Sha256::new();
        canonical.update(b"POST\n");
        canonical.update(uri.path());
        canonical.update(b"\n\n");
        let mut previous = "";
        let (mut host, mut target, mut timestamp) = (false, false, false);
        for name in signed.split(';') {
            if name <= previous {
                return Err(denied());
            }
            previous = name;
            match name {
                "host" => host = true,
                "x-amz-target" => target = true,
                "x-amz-date" => timestamp = true,
                _ => {}
            }
            canonical.update(name);
            canonical.update(b":");
            let mut words = header(name)?.split_ascii_whitespace();
            if let Some(first) = words.next() {
                canonical.update(first);
                for word in words {
                    canonical.update(b" ");
                    canonical.update(word);
                }
            }
            canonical.update(b"\n");
        }
        if !(host && target && timestamp) {
            return Err(denied());
        }
        let body_hash = hex_digest(Sha256::digest(body));
        if let Some(hash) = h.get("x-amz-content-sha256")
            && hash.as_bytes() != body_hash
        {
            return Err(denied());
        }
        canonical.update(b"\n");
        canonical.update(signed);
        canonical.update(b"\n");
        canonical.update(body_hash);

        let mut signer = self.signing_key(date);
        signer.update(b"AWS4-HMAC-SHA256\n");
        signer.update(stamp.as_bytes());
        signer.update(b"\n");
        signer.update(scope.as_bytes());
        signer.update(b"\n");
        signer.update(&hex_digest(canonical.finalize()));
        let mut sig = [0; 32];
        hex::decode_to_slice(signature.ok_or_else(denied)?, &mut sig).map_err(|_| denied())?;
        signer.verify_slice(&sig).map_err(|_| denied())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Sign the fixture using the full canonical strings independently of the
    // streaming verifier. The wire header deliberately contains extra spaces.
    fn signed(stamp: &str, body: &[u8]) -> HeaderMap {
        let date = &stamp[..8];
        let scope = format!("{date}/us-east-1/sqs/aws4_request");
        let names = "host;x-amz-date;x-amz-target;x-extra";
        let hash = hex::encode(Sha256::digest(body));
        let canonical = format!(
            "POST\n/jobs\n\nhost:localhost\nx-amz-date:{stamp}\nx-amz-target:AmazonSQS.SendMessage\nx-extra:a b\n\n{names}\n{hash}"
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical))
        );
        let mut key = b"AWS4fixture-secret".to_vec();
        for part in scope.split('/') {
            key = keyed(&key, part).finalize().into_bytes().to_vec();
        }
        let signature = hex::encode(keyed(&key, &string_to_sign).finalize().into_bytes());
        let auth = format!(
            "AWS4-HMAC-SHA256 Signature={signature}, Credential=fixture/{scope}, SignedHeaders={names}"
        );
        let mut h = HeaderMap::new();
        for (name, value) in [
            ("authorization", auth.as_str()),
            ("host", "localhost"),
            ("x-amz-date", stamp),
            ("x-amz-target", "AmazonSQS.SendMessage"),
            ("x-extra", " a   b "),
            ("x-amz-content-sha256", &hash),
        ] {
            h.insert(name, value.parse().unwrap());
        }
        h
    }

    #[test]
    fn signed_requests_verify_the_full_message_on_cache_hits() {
        let credentials = Credentials::new(
            "fixture".into(),
            "fixture-secret".into(),
            "us-east-1".into(),
        );
        let uri = Uri::from_static("/jobs");
        let body = br#"{"MessageBody":"same second"}"#;
        let stamp = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let mut h = signed(&stamp, body);
        assert!(credentials.verify(&h, &uri, body).is_ok());
        h.remove("x-amz-content-sha256");
        assert!(credentials.verify(&h, &uri, body).is_ok());
        assert!(credentials.verify(&h, &uri, b"changed").is_err());
        assert!(
            credentials
                .verify(&h, &Uri::from_static("/other"), body)
                .is_err()
        );
        h.insert("x-extra", "a c".parse().unwrap());
        assert!(credentials.verify(&h, &uri, body).is_err());
        let old = (Utc::now() - chrono::Duration::minutes(10))
            .format("%Y%m%dT%H%M%SZ")
            .to_string();
        let expired = signed(&old, body);
        for _ in 0..2 {
            assert!(credentials.verify(&expired, &uri, body).is_err());
        }
    }
}
