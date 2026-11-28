use crate::error::{Error, Result};
use md5::{Digest, Md5};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

// The experimental engine keeps transactional lease metadata in SQLite and immutable
// payloads in checksum-framed segments. A metadata transaction cannot reference
// a frame until the segment and its directory entry have reached durable storage.
pub struct Segments {
    dir: PathBuf,
    index: i64,
    file: File,
    size: u64,
    pub dirty: bool,
}
const LIMIT: u64 = 4 * 1024 * 1024;
impl Segments {
    fn path(dir: &std::path::Path, id: i64) -> PathBuf {
        dir.join(format!("{id:016x}.seg"))
    }
    pub fn open(dir: PathBuf) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut last = 0;
        for ent in fs::read_dir(&dir)? {
            let ent = ent?;
            if let Some(s) = ent
                .file_name()
                .to_str()
                .and_then(|s| s.strip_suffix(".seg"))
            {
                last = last.max(i64::from_str_radix(s, 16).map_err(Error::internal)?);
            }
        }
        // Start a fresh segment on every open. A torn uncommitted tail stays unreachable.
        Self::new_segment(dir, last + 1)
    }
    fn new_segment(dir: PathBuf, index: i64) -> Result<Self> {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(Self::path(&dir, index))?;
        File::open(&dir)?.sync_all()?;
        Ok(Self {
            dir,
            index,
            file,
            size: 0,
            dirty: false,
        })
    }
    pub fn append(&mut self, bytes: &[u8]) -> Result<(i64, u64, u32)> {
        if self.size >= LIMIT {
            self.flush()?;
            *self = Self::new_segment(self.dir.clone(), self.index + 1)?;
        }
        let start = self.file.stream_position()?;
        self.file.write_all(&(bytes.len() as u32).to_le_bytes())?;
        self.file.write_all(&crc32fast::hash(bytes).to_le_bytes())?;
        self.file.write_all(bytes)?;
        self.dirty = true;
        self.size = self.file.stream_position()?;
        Ok((self.index, start, bytes.len() as u32))
    }
    pub fn flush(&mut self) -> Result<()> {
        if self.dirty {
            self.file.sync_data()?;
            self.dirty = false;
        }
        Ok(())
    }
    pub fn read(&self, id: i64, offset: u64, size: u32) -> Result<Vec<u8>> {
        let mut f = File::open(Self::path(&self.dir, id))?;
        f.seek(SeekFrom::Start(offset))?;
        let mut head = [0u8; 8];
        f.read_exact(&mut head)?;
        if size > 6 * 1024 * 1024 || head[..4] != size.to_le_bytes() {
            return Err(Error::internal("invalid segment length"));
        }
        let mut bytes = vec![0; size as usize];
        f.read_exact(&mut bytes)?;
        if head[4..] != crc32fast::hash(&bytes).to_le_bytes() {
            return Err(Error::internal("segment checksum mismatch"));
        }
        Ok(bytes)
    }
    pub fn files(&self) -> Result<Vec<(i64, u64)>> {
        let mut out = vec![];
        for ent in fs::read_dir(&self.dir)? {
            let ent = ent?;
            if let Some(s) = ent
                .file_name()
                .to_str()
                .and_then(|s| s.strip_suffix(".seg"))
            {
                let id = i64::from_str_radix(s, 16).map_err(Error::internal)?;
                if id != self.index {
                    out.push((id, ent.metadata()?.len()));
                }
            }
        }
        out.sort();
        Ok(out)
    }
    pub fn remove(&self, id: i64) -> Result<()> {
        fs::remove_file(Self::path(&self.dir, id))?;
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
}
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
