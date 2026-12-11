//! Runs Praxis beside a Fluxer community. People sign in with their Fluxer
//! accounts, and a bot keeps Praxis's members in step with the community,
//! posts a card and a discussion thread for each proposal, applies passed
//! role changes in Fluxer and sends notifications as direct messages.
//! Everything here is off unless FLUXER_URL is set.

mod announce;
mod auth;
mod client;
mod forum;
mod roles;
mod sync;

use axum::Router;
use sea_orm::{
    prelude::Uuid, ActiveModelTrait, ConnectionTrait, DatabaseConnection,
    DbBackend, Set, Statement, TransactionTrait, Value,
};
use std::{env, sync::Arc};
use uuid::Uuid as NativeUuid;

use crate::{
    channels,
    common::{ApiError, AppResult},
    instance, servers,
};
use client::FluxerClient;
use entity::users as user_entity;

pub(crate) struct FluxerConfig {
    /// The Fluxer web address, such as https://chat.example.com
    url: String,
    /// Praxis's own public address, for the sign-in callback and card links
    public_url: String,
    guild_id: String,
    client_id: String,
    client_secret: String,
    sync_seconds: u64,
    client: FluxerClient,
}

impl FluxerConfig {
    pub(crate) fn from_env() -> Option<Arc<Self>> {
        let url = env::var("FLUXER_URL").ok()?;
        let read = |name: &str| match env::var(name) {
            Ok(value) if !value.is_empty() => Some(value),
            _ => {
                tracing::error!("{name} must be set when FLUXER_URL is set");
                None
            }
        };
        let bot_token = read("FLUXER_BOT_TOKEN")?;
        Some(Arc::new(Self {
            public_url: read("PRAXIS_PUBLIC_URL")?
                .trim_end_matches('/')
                .to_owned(),
            guild_id: read("FLUXER_GUILD_ID")?,
            client_id: read("FLUXER_CLIENT_ID")?,
            client_secret: read("FLUXER_CLIENT_SECRET")?,
            sync_seconds: env::var("FLUXER_SYNC_SECONDS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(15),
            client: FluxerClient::new(&url, bot_token),
            url: url.trim_end_matches('/').to_owned(),
        }))
    }
}

pub(crate) fn router(
    database: DatabaseConnection,
    jwt_secret: String,
    config: Option<Arc<FluxerConfig>>,
) -> Router {
    match config {
        Some(config) => auth::router(database, jwt_secret, config),
        None => Router::new(),
    }
}

pub(crate) fn spawn(database: DatabaseConnection, config: Arc<FluxerConfig>) {
    tokio::spawn(sync::run(database, config));
}

pub(super) fn internal_error(error: impl std::fmt::Display) -> ApiError {
    tracing::error!("fluxer: {error}");
    ApiError::new(
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        "Internal server error.",
    )
}

fn statement(sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(DbBackend::Postgres, sql, values)
}

pub(super) async fn linked_fluxer_id<C: ConnectionTrait>(
    database: &C,
    kind: &str,
    praxis_id: Uuid,
) -> AppResult<Option<String>> {
    let row = database
        .query_one(statement(
            "SELECT fluxer_id FROM fluxer_links \
             WHERE kind = $1 AND praxis_id = $2",
            vec![kind.into(), praxis_id.into()],
        ))
        .await
        .map_err(internal_error)?;
    row.map(|row| row.try_get::<String>("", "fluxer_id"))
        .transpose()
        .map_err(internal_error)
}

pub(super) async fn linked_praxis_id<C: ConnectionTrait>(
    database: &C,
    kind: &str,
    fluxer_id: &str,
) -> AppResult<Option<Uuid>> {
    let row = database
        .query_one(statement(
            "SELECT praxis_id FROM fluxer_links \
             WHERE kind = $1 AND fluxer_id = $2",
            vec![kind.into(), fluxer_id.into()],
        ))
        .await
        .map_err(internal_error)?;
    row.map(|row| row.try_get::<Uuid>("", "praxis_id"))
        .transpose()
        .map_err(internal_error)
}

pub(super) async fn save_link<C: ConnectionTrait>(
    database: &C,
    kind: &str,
    praxis_id: Uuid,
    fluxer_id: &str,
) -> AppResult<()> {
    database
        .execute(statement(
            "INSERT INTO fluxer_links (kind, praxis_id, fluxer_id) \
             VALUES ($1, $2, $3) ON CONFLICT (kind, praxis_id) \
             DO UPDATE SET fluxer_id = EXCLUDED.fluxer_id",
            vec![kind.into(), praxis_id.into(), fluxer_id.into()],
        ))
        .await
        .map_err(internal_error)?;
    Ok(())
}

pub(super) async fn get_state(
    database: &DatabaseConnection,
    key: &str,
) -> AppResult<Option<String>> {
    let row = database
        .query_one(statement(
            "SELECT value FROM fluxer_state WHERE key = $1",
            vec![key.into()],
        ))
        .await
        .map_err(internal_error)?;
    row.map(|row| row.try_get::<String>("", "value"))
        .transpose()
        .map_err(internal_error)
}

pub(super) async fn set_state(
    database: &DatabaseConnection,
    key: &str,
    value: &str,
) -> AppResult<()> {
    database
        .execute(statement(
            "INSERT INTO fluxer_state (key, value) VALUES ($1, $2) \
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
            vec![key.into(), value.into()],
        ))
        .await
        .map_err(internal_error)?;
    Ok(())
}

/// Finds the Praxis account for a Fluxer user, or creates one that joins
/// the default server and every channel in it, so the person counts in
/// every electorate. The community's owner becomes Praxis's admin, in place
/// of Praxis's rule that the first account to sign up does
pub(super) async fn find_or_create_user(
    database: &DatabaseConnection,
    fluxer_user_id: &str,
    name: &str,
    is_owner: bool,
) -> AppResult<Uuid> {
    if let Some(user_id) =
        linked_praxis_id(database, "user", fluxer_user_id).await?
    {
        return Ok(user_id);
    }

    let server_id = servers::default_server_id(database).await?;
    let transaction = database.begin().await.map_err(internal_error)?;
    let user = user_entity::ActiveModel {
        id: Set(NativeUuid::new_v4()),
        name: Set(name.chars().take(32).collect()),
        ..Default::default()
    }
    .insert(&transaction)
    .await
    .map_err(internal_error)?;
    servers::add_member_to_server(&transaction, server_id, user.id).await?;
    channels::add_member_to_all_server_channels(
        &transaction,
        server_id,
        user.id,
    )
    .await?;
    if is_owner {
        instance::instance_roles::service::create_admin_instance_role(
            &transaction,
            user.id,
        )
        .await?;
        servers::server_roles::service::create_admin_server_role(
            &transaction,
            server_id,
            user.id,
        )
        .await?;
    }
    save_link(&transaction, "user", user.id, fluxer_user_id).await?;
    transaction.commit().await.map_err(internal_error)?;

    Ok(user.id)
}

/// The Fluxer user who owns the community
async fn owner_id(
    config: &FluxerConfig,
) -> Result<String, client::FluxerError> {
    let guild = config
        .client
        .bot(
            reqwest::Method::GET,
            &format!("/guilds/{}", config.guild_id),
            None,
            None,
        )
        .await?;
    Ok(guild["owner_id"].as_str().unwrap_or_default().to_owned())
}

/// The name Praxis shows for a Fluxer member or user object
pub(super) fn display_name(member_or_user: &serde_json::Value) -> String {
    let user = member_or_user.get("user").unwrap_or(member_or_user);
    [
        &member_or_user["nick"],
        &user["global_name"],
        &user["username"],
    ]
    .into_iter()
    .find_map(|value| value.as_str().filter(|name| !name.is_empty()))
    .unwrap_or("Member")
    .to_owned()
}
