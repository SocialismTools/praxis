//! Sign-in with Fluxer accounts: an OAuth2 authorisation code grant with
//! PKCE. The callback hands the browser a Praxis session token in the URL
//! fragment, which the web app's /auth/fluxer page stores

use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, HeaderValue},
    response::{IntoResponse, Redirect, Response},
    routing::get,
    Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use jsonwebtoken::{encode, EncodingKey, Header};
use reqwest::{Method, Url};
use ring::rand::{SecureRandom, SystemRandom};
use sea_orm::{prelude::Uuid, DatabaseConnection};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use super::FluxerConfig;
use crate::users;

const COOKIE: &str = "praxis_fluxer_sign_in";
const ACCESS_TOKEN_TTL: Duration = Duration::from_secs(60 * 60 * 24 * 90);

#[derive(Clone)]
struct SignInState {
    database: DatabaseConnection,
    jwt_secret: Arc<str>,
    config: Arc<FluxerConfig>,
}

pub(super) fn router(
    database: DatabaseConnection,
    jwt_secret: String,
    config: Arc<FluxerConfig>,
) -> Router {
    Router::new()
        .route("/auth/fluxer", get(start))
        .route("/auth/fluxer/callback", get(callback))
        .with_state(SignInState {
            database,
            jwt_secret: Arc::from(jwt_secret),
            config,
        })
}

#[derive(Deserialize)]
struct StartQuery {
    /// Show Fluxer's sign-in and consent screens instead of trying a silent
    /// sign-in first
    interactive: Option<String>,
}

async fn start(
    State(state): State<SignInState>,
    Query(query): Query<StartQuery>,
) -> Response {
    let nonce = random_token(16);
    let verifier = random_token(32);
    let challenge = URL_SAFE_NO_PAD.encode(ring::digest::digest(
        &ring::digest::SHA256,
        verifier.as_bytes(),
    ));
    let mut params = vec![
        ("response_type", "code".to_owned()),
        ("client_id", state.config.client_id.clone()),
        ("redirect_uri", redirect_uri(&state.config)),
        ("scope", "identify".to_owned()),
        ("state", nonce.clone()),
        ("code_challenge", challenge),
        ("code_challenge_method", "S256".to_owned()),
    ];
    if query.interactive.is_none() {
        params.push(("prompt", "none".to_owned()));
    }
    let url = Url::parse_with_params(
        &format!("{}/api/v1/oauth2/authorize", state.config.url),
        &params,
    )
    .expect("FLUXER_URL is a valid URL");

    let cookie = format!(
        "{COOKIE}={nonce}.{verifier}; Path=/api/auth/fluxer; HttpOnly; \
         Secure; SameSite=Lax; Max-Age=600"
    );
    with_cookie(Redirect::to(url.as_str()), &cookie)
}

#[derive(Deserialize)]
struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

enum SignInError {
    /// The silent sign-in needs the person: show Fluxer's screens
    NeedsInteraction,
    Failed(String),
}

async fn callback(
    State(state): State<SignInState>,
    headers: HeaderMap,
    Query(query): Query<CallbackQuery>,
) -> Response {
    let clear = format!("{COOKIE}=; Path=/api/auth/fluxer; Max-Age=0");
    let target = match finish(&state, &headers, query).await {
        Ok(token) => format!("/auth/fluxer#token={token}"),
        Err(SignInError::NeedsInteraction) => {
            return with_cookie(
                Redirect::to("/api/auth/fluxer?interactive=1"),
                &clear,
            );
        }
        Err(SignInError::Failed(reason)) => {
            tracing::warn!("Fluxer sign-in failed: {reason}");
            "/auth/fluxer#error=failed".to_owned()
        }
    };
    with_cookie(
        Redirect::to(&format!("{}{target}", state.config.public_url)),
        &clear,
    )
}

async fn finish(
    state: &SignInState,
    headers: &HeaderMap,
    query: CallbackQuery,
) -> Result<String, SignInError> {
    if let Some(error) = query.error {
        return Err(match error.as_str() {
            "login_required" | "consent_required" => {
                SignInError::NeedsInteraction
            }
            _ => SignInError::Failed(error),
        });
    }
    let (nonce, verifier) = read_cookie(headers)
        .ok_or_else(|| SignInError::Failed("no sign-in cookie".into()))?;
    if query.state.as_deref() != Some(nonce.as_str()) {
        return Err(SignInError::Failed("state mismatch".into()));
    }
    let code = query
        .code
        .ok_or_else(|| SignInError::Failed("no code".into()))?;

    let config = &state.config;
    let failed = |error: reqwest::Error| SignInError::Failed(error.to_string());
    let token: Value = config
        .client
        .http
        .post(format!("{}/oauth2/token", config.client.api))
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", &code),
            ("redirect_uri", &redirect_uri(config)),
            ("code_verifier", &verifier),
            ("client_id", &config.client_id),
            ("client_secret", &config.client_secret),
        ])
        .send()
        .await
        .map_err(failed)?
        .json()
        .await
        .map_err(failed)?;
    let access_token = token["access_token"].as_str().ok_or_else(|| {
        SignInError::Failed(format!("token exchange: {token}"))
    })?;
    let fluxer_user: Value = config
        .client
        .http
        .get(format!("{}/oauth2/userinfo", config.client.api))
        .bearer_auth(access_token)
        .send()
        .await
        .map_err(failed)?
        .json()
        .await
        .map_err(failed)?;
    let fluxer_user_id = fluxer_user["id"].as_str().ok_or_else(|| {
        SignInError::Failed(format!("userinfo: {fluxer_user}"))
    })?;

    // Only members of the community get a Praxis account
    let member = config
        .client
        .bot(
            Method::GET,
            &format!("/guilds/{}/members/{fluxer_user_id}", config.guild_id),
            None,
            None,
        )
        .await
        .map_err(|error| SignInError::Failed(error.to_string()))?;

    let owner = super::owner_id(config)
        .await
        .map_err(|error| SignInError::Failed(error.to_string()))?;
    let user_id = super::find_or_create_user(
        &state.database,
        fluxer_user_id,
        &super::display_name(&member),
        owner == fluxer_user_id,
    )
    .await
    .map_err(|_| SignInError::Failed("could not create the account".into()))?;
    match users::get_account_status(&state.database, user_id).await {
        Ok(users::AccountStatus::Active) => {}
        _ => return Err(SignInError::Failed("account not active".into())),
    }

    issue_access_token(&state.jwt_secret, user_id)
        .map_err(|error| SignInError::Failed(error.to_string()))
}

/// Same claims as Praxis's own sign-in, so the rest of the API accepts it
#[derive(Serialize)]
struct Claims {
    sub: String,
    exp: u64,
}

fn issue_access_token(
    jwt_secret: &str,
    user_id: Uuid,
) -> jsonwebtoken::errors::Result<String> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    encode(
        &Header::default(),
        &Claims {
            sub: user_id.to_string(),
            exp: now + ACCESS_TOKEN_TTL.as_secs(),
        },
        &EncodingKey::from_secret(jwt_secret.as_bytes()),
    )
}

fn redirect_uri(config: &FluxerConfig) -> String {
    format!("{}/api/auth/fluxer/callback", config.public_url)
}

fn random_token(bytes: usize) -> String {
    let mut buffer = vec![0u8; bytes];
    SystemRandom::new()
        .fill(&mut buffer)
        .expect("the system random source works");
    URL_SAFE_NO_PAD.encode(buffer)
}

fn read_cookie(headers: &HeaderMap) -> Option<(String, String)> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(name, _)| *name == COOKIE)
        .and_then(|(_, value)| value.split_once('.'))
        .map(|(nonce, verifier)| (nonce.to_owned(), verifier.to_owned()))
}

fn with_cookie(redirect: Redirect, cookie: &str) -> Response {
    let mut response = redirect.into_response();
    if let Ok(value) = HeaderValue::from_str(cookie) {
        response.headers_mut().append(header::SET_COOKIE, value);
    }
    response
}
