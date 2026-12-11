//! Announcements the whole community sees: each new event once, and one
//! pinned message in a channel named "decisions" listing what's open to vote

use reqwest::Method;
use sea_orm::{prelude::Uuid, ConnectionTrait, DatabaseConnection};
use serde_json::{json, Value};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};

use super::{
    get_state, internal_error, save_link, set_state, statement,
    sync::{fluxer_channel, fluxer_error, short_time, title},
    FluxerConfig,
};
use crate::{common::AppResult, polls};

/// Posts each event made after the bot started in the channel of the
/// proposal that planned it, or the server's first channel
pub(super) async fn announce_events(
    database: &DatabaseConnection,
    config: &FluxerConfig,
) -> AppResult<()> {
    let started_at =
        get_state(database, "started_at").await?.unwrap_or_default();
    let rows = database
        .query_all(statement(
            "SELECT e.id, e.name, e.description, e.starts_at, e.location, s.slug, \
                    c.id AS channel_id, c.name AS channel_name \
             FROM events e \
             JOIN servers s ON s.id = e.server_id \
             LEFT JOIN poll_actions a ON a.id = e.source_poll_action_id \
             LEFT JOIN polls p ON p.id = a.poll_id \
             JOIN channels c ON c.id = COALESCE(p.channel_id, \
                  (SELECT id FROM channels WHERE server_id = e.server_id \
                   ORDER BY created_at LIMIT 1)) \
             LEFT JOIN fluxer_links l ON l.kind = 'event' AND l.praxis_id = e.id \
             WHERE l.praxis_id IS NULL AND e.created_at >= $1::timestamptz \
             ORDER BY e.created_at LIMIT 20",
            vec![started_at.into()],
        ))
        .await
        .map_err(internal_error)?;

    for row in rows {
        let event_id: Uuid = row.try_get("", "id").map_err(internal_error)?;
        let name: String = row.try_get("", "name").map_err(internal_error)?;
        let description: String =
            row.try_get("", "description").map_err(internal_error)?;
        let starts_at: chrono::DateTime<chrono::FixedOffset> =
            row.try_get("", "starts_at").map_err(internal_error)?;
        let location: Option<String> =
            row.try_get("", "location").map_err(internal_error)?;
        let slug: String = row.try_get("", "slug").map_err(internal_error)?;
        let channel_id: Uuid =
            row.try_get("", "channel_id").map_err(internal_error)?;
        let channel_name: String =
            row.try_get("", "channel_name").map_err(internal_error)?;

        let link = format!("{}/s/{slug}/events/{event_id}", config.public_url);
        let embed = json!({
            "title": name.chars().take(250).collect::<String>(),
            "url": link,
            "description": format!(
                "{}\n\n[Details and RSVP in Praxis]({link})",
                description.chars().take(1000).collect::<String>()
            ),
            "fields": [
                { "name": "When", "value": short_time(&starts_at.to_rfc3339()), "inline": true },
                { "name": "Where", "value": location.unwrap_or_else(|| "Online".into()), "inline": true },
            ],
        });
        let channel =
            fluxer_channel(database, config, channel_id, &channel_name).await?;
        // The nonce makes a retried send return the first message
        let nonce: String =
            event_id.simple().to_string().chars().take(25).collect();
        let message = config
            .client
            .bot(
                Method::POST,
                &format!("/channels/{channel}/messages"),
                Some(&json!({
                    "content": "New event",
                    "embeds": [embed],
                    "nonce": nonce,
                })),
                None,
            )
            .await
            .map_err(fluxer_error)?;
        let message_id = message["id"].as_str().unwrap_or_default();
        save_link(database, "event", event_id, message_id).await?;
    }
    Ok(())
}

/// Keeps one pinned message in the "decisions" channel listing the open
/// proposals. Without such a channel it does nothing
pub(super) async fn update_digest(
    database: &DatabaseConnection,
    config: &FluxerConfig,
) -> AppResult<()> {
    let rows = database
        .query_all(statement(
            "SELECT p.id, p.channel_id, c.server_id, s.slug FROM polls p \
             JOIN channels c ON c.id = p.channel_id \
             JOIN servers s ON s.id = c.server_id \
             WHERE p.poll_type = 'proposal' AND p.stage = 'voting' \
               AND p.hidden_at IS NULL \
             ORDER BY p.created_at LIMIT 25",
            vec![],
        ))
        .await
        .map_err(internal_error)?;
    let mut lines = Vec::new();
    for row in rows {
        let poll_id: Uuid = row.try_get("", "id").map_err(internal_error)?;
        let channel_id: Uuid =
            row.try_get("", "channel_id").map_err(internal_error)?;
        let server_id: Uuid =
            row.try_get("", "server_id").map_err(internal_error)?;
        let slug: String = row.try_get("", "slug").map_err(internal_error)?;
        let poll = polls::service::get_poll_response(
            database, server_id, channel_id, poll_id, None,
        )
        .await?;
        let poll: Value = serde_json::to_value(poll).map_err(internal_error)?;
        let until = poll["config"]["closingAt"]
            .as_str()
            .map(|closing| format!(", until {}", short_time(closing)))
            .unwrap_or_default();
        lines.push(format!(
            "- [{}]({}/s/{slug}/c/{channel_id}){until}",
            title(&poll).replace(['[', ']'], ""),
            config.public_url
        ));
    }
    let embed = json!({
        "title": "Open decisions",
        "description": if lines.is_empty() {
            "Nothing is open to vote on.".to_owned()
        } else {
            lines.join("\n")
        },
    });

    let hash = {
        let mut hasher = DefaultHasher::new();
        embed.to_string().hash(&mut hasher);
        hasher.finish().to_string()
    };
    if get_state(database, "digest_hash").await?.as_deref() == Some(&hash) {
        return Ok(());
    }

    let message = get_state(database, "digest_message").await?;
    let cached = get_state(database, "digest_channel")
        .await?
        .filter(|channel| !channel.is_empty());
    let channel = match cached {
        Some(channel) => channel,
        None => {
            let channels = config
                .client
                .bot(
                    Method::GET,
                    &format!("/guilds/{}/channels", config.guild_id),
                    None,
                    None,
                )
                .await
                .map_err(fluxer_error)?;
            let Some(channel) = channels
                .as_array()
                .into_iter()
                .flatten()
                .find(|channel| {
                    channel["type"] == 0 && channel["name"] == "decisions"
                })
                .and_then(|channel| channel["id"].as_str())
            else {
                // Checked again when the list next changes
                return set_state(database, "digest_hash", &hash).await;
            };
            set_state(database, "digest_channel", channel).await?;
            channel.to_owned()
        }
    };

    let edited = match &message {
        Some(message) => config
            .client
            .bot(
                Method::PATCH,
                &format!("/channels/{channel}/messages/{message}"),
                Some(&json!({ "embeds": [embed] })),
                None,
            )
            .await
            .is_ok(),
        None => false,
    };
    if !edited {
        // First run, or someone deleted the message: post and pin a new one
        let posted = match config
            .client
            .bot(
                Method::POST,
                &format!("/channels/{channel}/messages"),
                Some(&json!({ "embeds": [embed] })),
                None,
            )
            .await
        {
            Ok(posted) => posted,
            Err(error) => {
                // The channel may be gone: look for it again next time
                set_state(database, "digest_channel", "").await?;
                return Err(fluxer_error(error));
            }
        };
        let message = posted["id"].as_str().unwrap_or_default().to_owned();
        config
            .client
            .bot(
                Method::PUT,
                &format!("/channels/{channel}/pins/{message}"),
                None,
                None,
            )
            .await
            .map_err(fluxer_error)?;
        set_state(database, "digest_message", &message).await?;
    }
    set_state(database, "digest_hash", &hash).await
}
