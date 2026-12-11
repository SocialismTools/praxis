//! A small Fluxer REST client. Bot calls retry a short rate limit once and
//! sort failures into ones worth retrying later and ones a person must fix

use reqwest::{Method, StatusCode};
use serde_json::Value;
use std::{fmt, time::Duration};

#[derive(Debug)]
pub(super) enum FluxerError {
    /// A rate limit, an outage or a network error: try again later
    Transient(String),
    /// Fluxer refused the request, such as a missing permission or a
    /// deleted role: a person has to fix the cause first
    Refused(String),
}

impl fmt::Display for FluxerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transient(message) | Self::Refused(message) => {
                formatter.write_str(message)
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct FluxerClient {
    pub(super) http: reqwest::Client,
    /// The API root, such as https://chat.example.com/api/v1
    pub(super) api: String,
    bot_token: String,
}

impl FluxerClient {
    pub(super) fn new(base_url: &str, bot_token: String) -> Self {
        let http = reqwest::Client::builder()
            .user_agent("Praxis")
            .timeout(Duration::from_secs(30))
            .build()
            .expect("the HTTP client settings are valid");
        Self {
            http,
            api: format!("{}/api/v1", base_url.trim_end_matches('/')),
            bot_token,
        }
    }

    pub(super) async fn bot(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        audit_reason: Option<&str>,
    ) -> Result<Value, FluxerError> {
        let mut retried = false;
        loop {
            let mut request = self
                .http
                .request(method.clone(), format!("{}{path}", self.api))
                .header("Authorization", format!("Bot {}", self.bot_token));
            if let Some(reason) = audit_reason {
                request = request.header("X-Audit-Log-Reason", reason);
            }
            if let Some(body) = body {
                request = request.json(body);
            }
            let response = request
                .send()
                .await
                .map_err(|error| FluxerError::Transient(error.to_string()))?;
            let status = response.status();
            let text = response.text().await.unwrap_or_default();

            if status.is_success() {
                return Ok(serde_json::from_str(&text).unwrap_or(Value::Null));
            }
            if status == StatusCode::TOO_MANY_REQUESTS && !retried {
                let wait = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|body| body["retry_after"].as_f64())
                    .unwrap_or(1.0);
                if wait <= 10.0 {
                    retried = true;
                    tokio::time::sleep(Duration::from_secs_f64(wait)).await;
                    continue;
                }
            }

            let message = format!(
                "{method} {path} returned {}: {}",
                status.as_u16(),
                text.chars().take(300).collect::<String>()
            );
            return Err(
                if status == StatusCode::TOO_MANY_REQUESTS
                    || status.is_server_error()
                {
                    FluxerError::Transient(message)
                } else {
                    FluxerError::Refused(message)
                },
            );
        }
    }
}
