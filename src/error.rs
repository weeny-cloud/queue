use serde_json::{Value, json};

#[derive(Debug)]
pub struct Error {
    pub code: &'static str,
    pub message: String,
    pub status: u16,
}
impl Error {
    pub fn bad(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            status: 400,
        }
    }
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::bad("InvalidParameterValue", message)
    }
    pub fn internal(detail: impl std::fmt::Display) -> Self {
        eprintln!("queue storage error: {detail}");
        Self {
            code: "InternalError",
            message: "Queue storage operation failed".into(),
            status: 500,
        }
    }
    pub fn body(&self) -> Value {
        json!({"__type": self.code, "message": self.message})
    }
}
#[cfg(feature = "sqlite")]
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self::internal(e)
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::internal(e)
    }
}
pub type Result<T> = std::result::Result<T, Error>;
