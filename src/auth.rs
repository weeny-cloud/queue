use crate::error::Error;
use axum::http::{HeaderMap, Uri};
use chrono::{NaiveDateTime, Utc};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

type Hmac256 = Hmac<Sha256>;
fn keyed(key: &[u8], value: &str) -> Hmac256 {
    let mut h = Hmac256::new_from_slice(key).expect("HMAC accepts arbitrary key lengths");
    h.update(value.as_bytes());
    h
}
fn denied() -> Error {
    Error {
        code: "SignatureDoesNotMatch",
        message: "Invalid or expired SigV4 request".into(),
        status: 403,
    }
}
pub struct Credentials {
    key: String,
    secret: String,
    region: String,
    signing: std::sync::RwLock<Option<(String, [u8; 32])>>,
}

impl Credentials {
    pub fn new(key: String, secret: String, region: String) -> Self {
        Self {
            key,
            secret,
            region,
            signing: Default::default(),
        }
    }

    // Region and service are fixed for this credential. The date, including
    // the previously validated UTC skew, is the only changing scope element.
    fn signing_key(&self, date: &str) -> [u8; 32] {
        if let Some((cached, key)) = &*self.signing.read().unwrap()
            && cached == date
        {
            return *key;
        }
        let date_key = keyed(format!("AWS4{}", self.secret).as_bytes(), date)
            .finalize()
            .into_bytes();
        let region_key = keyed(&date_key, &self.region).finalize().into_bytes();
        let service_key = keyed(&region_key, "sqs").finalize().into_bytes();
        let key = keyed(&service_key, "aws4_request")
            .finalize()
            .into_bytes()
            .into();
        *self.signing.write().unwrap() = Some((date.to_owned(), key));
        key
    }
    pub fn verify(&self, h: &HeaderMap, uri: &Uri, body: &[u8]) -> Result<(), Error> {
        let header = |name: &str| h.get(name).and_then(|v| v.to_str().ok()).ok_or_else(denied);
        let auth = header("authorization")?
            .strip_prefix("AWS4-HMAC-SHA256 ")
            .ok_or_else(denied)?;
        let fields: std::collections::BTreeMap<_, _> = auth
            .split(',')
            .map(|s| s.trim().split_once('=').ok_or_else(denied))
            .collect::<Result<_, _>>()?;
        let cred: Vec<_> = fields
            .get("Credential")
            .ok_or_else(denied)?
            .split('/')
            .collect();
        let stamp = header("x-amz-date")?;
        let time = NaiveDateTime::parse_from_str(stamp, "%Y%m%dT%H%M%SZ")
            .map_err(|_| denied())?
            .and_utc();
        if (Utc::now() - time).num_seconds().abs() > 300
            || cred.len() != 5
            || cred[0] != self.key
            || cred[1] != &stamp[..8]
            || cred[2] != self.region
            || cred[3] != "sqs"
            || cred[4] != "aws4_request"
        {
            return Err(denied());
        }
        let signed = *fields.get("SignedHeaders").ok_or_else(denied)?;
        let names: Vec<_> = signed.split(';').collect();
        if names.windows(2).any(|p| p[0] >= p[1])
            || !["host", "x-amz-target", "x-amz-date"]
                .iter()
                .all(|key| names.contains(key))
        {
            return Err(denied());
        }
        let mut canonical_headers = String::new();
        for name in names {
            canonical_headers.push_str(&format!(
                "{name}:{}\n",
                header(name)?
                    .split_ascii_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
            ));
        }
        if uri.query().is_some() {
            return Err(denied());
        }
        let digest = hex::encode(Sha256::digest(body));
        if let Some(hash) = h.get("x-amz-content-sha256")
            && hash.as_bytes() != digest.as_bytes()
        {
            return Err(denied());
        }
        let canonical = format!(
            "POST\n{}\n\n{canonical_headers}\n{signed}\n{digest}",
            uri.path()
        );
        let scope = cred[1..].join("/");
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical))
        );
        let key = self.signing_key(cred[1]);
        let sig =
            hex::decode(*fields.get("Signature").ok_or_else(denied)?).map_err(|_| denied())?;
        keyed(&key, &to_sign)
            .verify_slice(&sig)
            .map_err(|_| denied())
    }
}
