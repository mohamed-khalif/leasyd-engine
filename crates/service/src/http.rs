//! HTTP answers in API Gateway's proxy format (`statusCode`, `headers`, `body` as text).

use serde_json::{Value, json};

/// An HTTP answer.
#[must_use]
pub fn answer(status: u16, body: &Value, retry_after: Option<u32>) -> Value {
    let text = body.as_str().map_or_else(|| body.to_string(), str::to_owned);
    answer_text(status, &text, retry_after)
}

/// An HTTP answer whose body is already JSON text.
#[must_use]
pub fn answer_text(status: u16, body: &str, retry_after: Option<u32>) -> Value {
    let mut headers = json!({"Content-Type": "application/json"});
    if let Some(s) = retry_after {
        headers["Retry-After"] = json!(s.to_string());
    }
    json!({"statusCode": status, "headers": headers, "body": body, "isBase64Encoded": false})
}

/// `{"error": msg}` with a status.
#[must_use]
pub fn error(status: u16, msg: &str, retry_after: Option<u32>) -> Value {
    answer(status, &json!({"error": msg}), retry_after)
}
