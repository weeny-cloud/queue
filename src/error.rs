use serde_json::{Value, json};

#[derive(Debug)]
#[cfg_attr(feature = "cluster", derive(serde::Serialize, serde::Deserialize))]
pub struct Error {
    pub code: String,
    pub message: String,
    pub status: u16,
}
impl Error {
    pub fn bad(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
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
            code: "InternalError".into(),
            message: "Queue storage operation failed".into(),
            status: 500,
        }
    }
    #[cfg(feature = "cluster")]
    pub fn unavailable() -> Self {
        Self {
            code: "ServiceUnavailable".into(),
            message: "Queue cluster could not confirm the operation".into(),
            status: 503,
        }
    }
    pub fn body(&self) -> Value {
        let code = match self.query_code_prefix() {
            Some(_) => format!("com.amazonaws.sqs#{}", self.code),
            None => self.code.clone(),
        };
        json!({"__type": code, "message": self.message})
    }

    pub fn query_error(&self) -> Option<String> {
        self.query_code_prefix()
            .map(|prefix| format!("{prefix}{};Sender", self.code))
    }

    fn query_code_prefix(&self) -> Option<&'static str> {
        match self.code.as_str() {
            "EmptyBatchRequest"
            | "TooManyEntriesInBatchRequest"
            | "BatchEntryIdsNotDistinct"
            | "InvalidBatchEntryId"
            | "BatchRequestTooLong" => Some("AWS.SimpleQueueService."),
            "InvalidMessageContents" => Some(""),
            _ => None,
        }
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
