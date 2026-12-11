//! Applies passed role proposals in Fluxer. Praxis changes its own roles in
//! the same step as passing a proposal; this follows afterwards, so each
//! change has a state on its card: applying, done, in Praxis only, or failed
//! with the reason. Outages are retried with backoff. When Fluxer refuses,
//! such as for a deleted role, the bot says so in the proposal's thread and
//! tries again once someone reacts there with 🔁.
//!
//! Only roles created by Praxis proposals exist in Fluxer. Roles Fluxer
//! sets from sign-in groups are never linked, so proposals can't undo them.

use reqwest::Method;
use sea_orm::{prelude::Uuid, ConnectionTrait, DatabaseConnection};
use serde_json::{json, Value};

use super::{
    client::FluxerError, internal_error, linked_fluxer_id, save_link,
    statement, FluxerConfig,
};
use crate::common::AppResult;

/// Transient failures are retried this many times before the change counts
/// as failed and needs a person
const MAX_ATTEMPTS: i32 = 8;
const RETRY: &str = "%F0%9F%94%81";

pub(super) async fn apply(
    database: &DatabaseConnection,
    config: &FluxerConfig,
) -> AppResult<()> {
    retry_on_reaction(database, config).await?;

    let rows = database
        .query_all(statement(
            "SELECT p.id, pa.id AS action_id, pa.action_type::text AS action_type, \
                    fp.channel_id, fp.thread_id, fp.action_attempts \
             FROM polls p \
             JOIN poll_actions pa ON pa.poll_id = p.id \
             JOIN fluxer_proposals fp ON fp.poll_id = p.id \
             WHERE p.stage = 'ratified' AND pa.executed_at IS NOT NULL \
               AND pa.action_type IN ('create-role', 'change-role') \
               AND (fp.action_state IS NULL OR fp.action_state = 'pending') \
               AND (fp.action_next_at IS NULL OR fp.action_next_at <= now())",
            vec![],
        ))
        .await
        .map_err(internal_error)?;

    for row in rows {
        let poll_id: Uuid = row.try_get("", "id").map_err(internal_error)?;
        let action_id: Uuid =
            row.try_get("", "action_id").map_err(internal_error)?;
        let action_type: String =
            row.try_get("", "action_type").map_err(internal_error)?;
        let attempts: i32 =
            row.try_get("", "action_attempts").map_err(internal_error)?;
        let channel: String =
            row.try_get("", "channel_id").map_err(internal_error)?;
        let thread: Option<String> =
            row.try_get("", "thread_id").map_err(internal_error)?;
        set_state(database, poll_id, "pending", None, attempts).await?;

        let reason = format!("Praxis proposal {poll_id}");
        let result = match action_type.as_str() {
            "create-role" => {
                create_role(database, config, poll_id, &reason).await
            }
            _ => change_role(database, config, action_id, &reason).await,
        };
        match result {
            Ok(state) => set_state(database, poll_id, state, None, 0).await?,
            Err(FluxerError::Transient(error))
                if attempts + 1 < MAX_ATTEMPTS =>
            {
                database
                    .execute(statement(
                        "UPDATE fluxer_proposals SET action_attempts = $2, \
                         action_error = $3, action_next_at = now() + \
                         make_interval(secs => LEAST(30 * power(2, $2), 3600)), \
                         updated_at = now() WHERE poll_id = $1",
                        vec![poll_id.into(), (attempts + 1).into(), error.into()],
                    ))
                    .await
                    .map_err(internal_error)?;
            }
            Err(error) => {
                let error = error.to_string();
                set_state(
                    database,
                    poll_id,
                    "failed",
                    Some(&error),
                    attempts + 1,
                )
                .await?;
                let target = thread.unwrap_or(channel);
                let message = config
                    .client
                    .bot(
                        Method::POST,
                        &format!("/channels/{target}/messages"),
                        Some(&json!({ "content": format!(
                            "This passed, but I couldn't make the change in Fluxer: {error}\n\
                             Once that's fixed, react to this message with 🔁 and I'll try again."
                        ) })),
                        None,
                    )
                    .await;
                if let Ok(message) = message {
                    database
                        .execute(statement(
                            "UPDATE fluxer_proposals SET action_message_id = $2 \
                             WHERE poll_id = $1",
                            vec![poll_id.into(), message["id"].as_str().unwrap_or("").into()],
                        ))
                        .await
                        .map_err(internal_error)?;
                }
            }
        }
    }
    Ok(())
}

async fn set_state(
    database: &DatabaseConnection,
    poll_id: Uuid,
    state: &str,
    error: Option<&str>,
    attempts: i32,
) -> AppResult<()> {
    database
        .execute(statement(
            "UPDATE fluxer_proposals SET action_state = $2, action_error = $3, \
             action_attempts = $4, action_next_at = NULL, updated_at = now() \
             WHERE poll_id = $1",
            vec![poll_id.into(), state.into(), error.map(str::to_owned).into(), attempts.into()],
        ))
        .await
        .map_err(internal_error)?;
    Ok(())
}

/// Puts a failed change back in the queue once someone reacts with 🔁
async fn retry_on_reaction(
    database: &DatabaseConnection,
    config: &FluxerConfig,
) -> AppResult<()> {
    let rows = database
        .query_all(statement(
            "SELECT poll_id, COALESCE(thread_id, channel_id) AS target, action_message_id \
             FROM fluxer_proposals \
             WHERE action_state = 'failed' AND action_message_id IS NOT NULL",
            vec![],
        ))
        .await
        .map_err(internal_error)?;
    for row in rows {
        let poll_id: Uuid =
            row.try_get("", "poll_id").map_err(internal_error)?;
        let target: String =
            row.try_get("", "target").map_err(internal_error)?;
        let message: String = row
            .try_get("", "action_message_id")
            .map_err(internal_error)?;
        let path =
            format!("/channels/{target}/messages/{message}/reactions/{RETRY}");
        let Ok(users) = config.client.bot(Method::GET, &path, None, None).await
        else {
            continue;
        };
        let asked = users.as_array().is_some_and(|users| {
            users.iter().any(|user| user["bot"].as_bool() != Some(true))
        });
        if asked {
            set_state(database, poll_id, "pending", None, 0).await?;
            let _ = config.client.bot(Method::DELETE, &path, None, None).await;
        }
    }
    Ok(())
}

async fn create_role(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    poll_id: Uuid,
    reason: &str,
) -> Result<&'static str, FluxerError> {
    // Praxis records the role a proposal created in its audit log
    let row = database
        .query_one(statement(
            "SELECT target_id FROM moderation_actions \
             WHERE proposal_id = $1 AND action = 'create_role' LIMIT 1",
            vec![poll_id.into()],
        ))
        .await
        .map_err(database_error)?
        .ok_or_else(|| {
            FluxerError::Refused("Praxis has no record of the new role".into())
        })?;
    let role_id: Uuid = row.try_get("", "target_id").map_err(database_error)?;
    ensure_role(database, config, role_id, reason).await?;
    Ok("applied")
}

/// Creates the Fluxer role for a Praxis role if it has none yet, and gives it
/// to every linked member who holds the role in Praxis
async fn ensure_role(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    role_id: Uuid,
    reason: &str,
) -> Result<String, FluxerError> {
    let fluxer_role = match linked_fluxer_id(database, "role", role_id)
        .await
        .map_err(database_error)?
    {
        Some(id) => id,
        None => {
            // ponytail: a crash between creating the role and saving the link
            // makes a retry create it twice; matching by name instead could
            // adopt a role Fluxer manages from sign-in groups
            let created = config
                .client
                .bot(
                    Method::POST,
                    &format!("/guilds/{}/roles", config.guild_id),
                    Some(&role_body(database, role_id).await?),
                    Some(reason),
                )
                .await?;
            let id = created["id"].as_str().unwrap_or_default().to_owned();
            save_link(database, "role", role_id, &id)
                .await
                .map_err(database_error)?;
            id
        }
    };

    let members = database
        .query_all(statement(
            "SELECT l.fluxer_id FROM server_role_members m \
             JOIN fluxer_links l ON l.kind = 'user' AND l.praxis_id = m.user_id \
             WHERE m.server_role_id = $1",
            vec![role_id.into()],
        ))
        .await
        .map_err(database_error)?;
    for member in members {
        let user: String =
            member.try_get("", "fluxer_id").map_err(database_error)?;
        set_member_role(config, &user, &fluxer_role, true, reason).await?;
    }
    Ok(fluxer_role)
}

async fn change_role(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    action_id: Uuid,
    reason: &str,
) -> Result<&'static str, FluxerError> {
    let row = database
        .query_one(statement(
            "SELECT id, server_role_id FROM poll_action_roles WHERE poll_action_id = $1",
            vec![action_id.into()],
        ))
        .await
        .map_err(database_error)?
        .ok_or_else(|| FluxerError::Refused("the proposal names no role".into()))?;
    let action_role_id: Uuid = row.try_get("", "id").map_err(database_error)?;
    let Some(role_id) = row
        .try_get::<Option<Uuid>>("", "server_role_id")
        .map_err(database_error)?
    else {
        return Ok("praxis-only");
    };
    let Some(fluxer_role) = linked_fluxer_id(database, "role", role_id)
        .await
        .map_err(database_error)?
    else {
        // A role that only exists in Praxis, such as its own admin role
        return Ok("praxis-only");
    };

    let updated = config
        .client
        .bot(
            Method::PATCH,
            &format!("/guilds/{}/roles/{fluxer_role}", config.guild_id),
            Some(&role_body(database, role_id).await?),
            Some(reason),
        )
        .await;
    if matches!(&updated, Err(FluxerError::Refused(message)) if message.contains("UNKNOWN_ROLE"))
    {
        // Someone deleted the role in Fluxer: make it again from Praxis, with
        // everyone who holds it there
        database
            .execute(statement(
                "DELETE FROM fluxer_links WHERE kind = 'role' AND praxis_id = $1",
                vec![role_id.into()],
            ))
            .await
            .map_err(database_error)?;
        ensure_role(database, config, role_id, reason).await?;
        return Ok("applied");
    }
    updated?;

    let changes = database
        .query_all(statement(
            "SELECT l.fluxer_id, m.change_type::text AS change_type \
             FROM poll_action_role_members m \
             JOIN fluxer_links l ON l.kind = 'user' AND l.praxis_id = m.user_id \
             WHERE m.poll_action_role_id = $1",
            vec![action_role_id.into()],
        ))
        .await
        .map_err(database_error)?;
    for change in changes {
        let user: String =
            change.try_get("", "fluxer_id").map_err(database_error)?;
        let kind: String =
            change.try_get("", "change_type").map_err(database_error)?;
        set_member_role(config, &user, &fluxer_role, kind == "add", reason)
            .await?;
    }
    Ok("applied")
}

async fn set_member_role(
    config: &FluxerConfig,
    user: &str,
    role: &str,
    add: bool,
    reason: &str,
) -> Result<(), FluxerError> {
    let method = if add { Method::PUT } else { Method::DELETE };
    config
        .client
        .bot(
            method,
            &format!("/guilds/{}/members/{user}/roles/{role}", config.guild_id),
            None,
            Some(reason),
        )
        .await
        .map(|_| ())
}

/// The Fluxer role matching a Praxis role's name, colour and powers
async fn role_body(
    database: &DatabaseConnection,
    role_id: Uuid,
) -> Result<Value, FluxerError> {
    let role = database
        .query_one(statement(
            "SELECT name, color FROM server_roles WHERE id = $1",
            vec![role_id.into()],
        ))
        .await
        .map_err(database_error)?
        .ok_or_else(|| {
            FluxerError::Refused("the role was deleted in Praxis".into())
        })?;
    let name: String = role.try_get("", "name").map_err(database_error)?;
    let color: String = role.try_get("", "color").map_err(database_error)?;
    let subjects = database
        .query_all(statement(
            "SELECT subject::text AS subject, action::text AS action \
             FROM server_role_permissions WHERE server_role_id = $1",
            vec![role_id.into()],
        ))
        .await
        .map_err(database_error)?;
    let mut permissions: u64 = 0;
    for row in subjects {
        let subject: String =
            row.try_get("", "subject").map_err(database_error)?;
        let action: String =
            row.try_get("", "action").map_err(database_error)?;
        if action != "read" {
            permissions |= fluxer_permissions(&subject);
        }
    }
    Ok(json!({
        "name": name,
        "color": u32::from_str_radix(color.trim_start_matches('#'), 16).unwrap_or(0),
        "permissions": permissions.to_string(),
    }))
}

/// Praxis's role powers in Fluxer's terms. Proposals, blocks and calls have
/// no Fluxer equivalent and stay in Praxis
fn fluxer_permissions(subject: &str) -> u64 {
    match subject {
        "all" => 1 << 3,                   // ADMINISTRATOR
        "ServerConfig" => 1 << 5,          // MANAGE_GUILD
        "Channel" => (1 << 4) | (1 << 34), // MANAGE_CHANNELS, MANAGE_THREADS
        "Invite" => 1,                     // CREATE_INSTANT_INVITE
        "Message" => 1 << 13,              // MANAGE_MESSAGES
        "ServerRole" => 1 << 28,           // MANAGE_ROLES
        "ServerMember" => (1 << 1) | (1 << 2) | (1 << 40), // KICK, BAN, MODERATE
        "AuditLog" => 1 << 7,                              // VIEW_AUDIT_LOG
        _ => 0,
    }
}

fn database_error(error: impl std::fmt::Display) -> FluxerError {
    FluxerError::Transient(format!("database: {error}"))
}
