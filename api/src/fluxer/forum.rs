//! Follows a proposal that its author moved to a Praxis forum. Fluxer can't
//! move a thread, so the bot opens a forum post with the card, copies the
//! old thread's messages into it under each author's name and avatar, then
//! points the old card and thread at the post and locks the thread

use reqwest::Method;
use sea_orm::{prelude::Uuid, ConnectionTrait, DatabaseConnection};
use serde_json::{json, Value};

use super::{
    get_state, internal_error, linked_fluxer_id, save_link, set_state,
    statement,
    sync::{card_for, fluxer_error},
    FluxerConfig,
};
use crate::common::AppResult;

/// Webhooks may post 60 messages a minute; at most this many per pass keeps
/// a long discussion under that at the usual 15-second pass
const COPY_PER_PASS: usize = 12;

pub(super) async fn follow_moves(
    database: &DatabaseConnection,
    config: &FluxerConfig,
) -> AppResult<()> {
    let rows = database
        .query_all(statement(
            "SELECT f.poll_id, f.channel_id AS forum_id, c.name AS forum_name, \
                    x.channel_id, x.message_id, x.thread_id \
             FROM forum_posts f \
             JOIN channels c ON c.id = f.channel_id \
             JOIN fluxer_proposals x ON x.poll_id = f.poll_id \
             LEFT JOIN fluxer_links l ON l.kind = 'forum_post' AND l.praxis_id = f.poll_id \
             WHERE l.praxis_id IS NULL",
            vec![],
        ))
        .await
        .map_err(internal_error)?;
    for row in rows {
        let poll_id: Uuid =
            row.try_get("", "poll_id").map_err(internal_error)?;
        let forum_id: Uuid =
            row.try_get("", "forum_id").map_err(internal_error)?;
        let forum_name: String =
            row.try_get("", "forum_name").map_err(internal_error)?;
        let get = |column: &str| {
            row.try_get::<Option<String>>("", column).ok().flatten()
        };
        let forum =
            fluxer_forum(database, config, forum_id, &forum_name).await?;
        let (embed, hash, title) = card_for(database, config, poll_id).await?;
        let post = config
            .client
            .bot(
                Method::POST,
                &format!("/channels/{forum}/threads"),
                Some(&json!({
                    "name": title.chars().take(100).collect::<String>(),
                    "message": { "embeds": [embed] },
                })),
                None,
            )
            .await
            .map_err(fluxer_error)?;
        let post_id = post["id"].as_str().unwrap_or_default().to_owned();
        let old = json!({
            "channel": get("channel_id"),
            "message": get("message_id"),
            "thread": get("thread_id"),
            "post": post_id,
            "after": "0",
        });
        set_state(database, &format!("move:{poll_id}"), &old.to_string())
            .await?;
        // Card updates and thread posts go to the forum post from now on
        database
            .execute(statement(
                "UPDATE fluxer_proposals SET channel_id = $2, message_id = $2, \
                    thread_id = $2, card_hash = $3, updated_at = now() \
                 WHERE poll_id = $1",
                vec![poll_id.into(), post_id.clone().into(), hash.into()],
            ))
            .await
            .map_err(internal_error)?;
        save_link(database, "forum_post", poll_id, &post_id).await?;
    }

    let moves = database
        .query_all(statement(
            "SELECT key, value FROM fluxer_state \
             WHERE key LIKE 'move:%' AND value <> ''",
            vec![],
        ))
        .await
        .map_err(internal_error)?;
    for row in moves {
        let key: String = row.try_get("", "key").map_err(internal_error)?;
        let value: String = row.try_get("", "value").map_err(internal_error)?;
        let mut state: Value =
            serde_json::from_str(&value).map_err(internal_error)?;
        copy_some(database, config, &mut state).await?;
        let value = if state["done"] == true {
            String::new()
        } else {
            state.to_string()
        };
        set_state(database, &key, &value).await?;
    }
    Ok(())
}

/// Copies the next few messages of the old thread, and finishes the move
/// once none are left
async fn copy_some(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    state: &mut Value,
) -> AppResult<()> {
    let post = state["post"].as_str().unwrap_or_default().to_owned();
    let link = format!("{}/channels/{}/{post}", config.url, config.guild_id);
    if let Some(thread) = state["thread"].as_str().map(str::to_owned) {
        let after = state["after"].as_str().unwrap_or("0").to_owned();
        let page = config
            .client
            .bot(
                Method::GET,
                &format!("/channels/{thread}/messages?limit=100&after={after}"),
                None,
                None,
            )
            .await
            .map_err(fluxer_error)?;
        let mut messages = page.as_array().cloned().unwrap_or_default();
        messages.sort_by_key(|message| {
            message["id"]
                .as_str()
                .unwrap_or("0")
                .parse::<u64>()
                .unwrap_or(0)
        });
        if !messages.is_empty() {
            let webhook = forum_webhook(database, config, &post).await?;
            for message in messages.iter().take(COPY_PER_PASS) {
                let id = message["id"].as_str().unwrap_or("0");
                // Plain messages and replies only, and none of the bot's own
                let kind = message["type"].as_i64().unwrap_or(0);
                if (kind == 0 || kind == 19)
                    && message["author"]["bot"].as_bool() != Some(true)
                {
                    copy_message(config, &webhook, &post, message).await?;
                }
                state["after"] = json!(id);
            }
            return Ok(());
        }
        config
            .client
            .bot(
                Method::POST,
                &format!("/channels/{thread}/messages"),
                Some(&json!({ "content": format!("This discussion moved to the forum: {link}") })),
                None,
            )
            .await
            .map_err(fluxer_error)?;
        config
            .client
            .bot(
                Method::PATCH,
                &format!("/channels/{thread}"),
                Some(&json!({ "locked": true, "archived": true })),
                Some("Moved to the forum in Praxis"),
            )
            .await
            .map_err(fluxer_error)?;
    }
    if let (Some(channel), Some(message)) =
        (state["channel"].as_str(), state["message"].as_str())
    {
        config
            .client
            .bot(
                Method::PATCH,
                &format!("/channels/{channel}/messages/{message}"),
                Some(&json!({
                    "content": format!("Moved to the forum: {link}"),
                    "embeds": [],
                })),
                None,
            )
            .await
            .map_err(fluxer_error)?;
    }
    state["done"] = json!(true);
    Ok(())
}

async fn copy_message(
    config: &FluxerConfig,
    webhook: &str,
    post: &str,
    message: &Value,
) -> AppResult<()> {
    let author = &message["author"];
    let mut content =
        message["content"].as_str().unwrap_or_default().to_owned();
    for attachment in message["attachments"].as_array().into_iter().flatten() {
        if let Some(url) = attachment["url"].as_str() {
            content.push('\n');
            content.push_str(url);
        }
    }
    if content.trim().is_empty() {
        return Ok(());
    }
    let mut body = json!({
        "content": content.chars().take(2000).collect::<String>(),
        "username": super::display_name(author).chars().take(80).collect::<String>(),
        "allowed_mentions": { "parse": [] },
    });
    if let (Some(id), Some(avatar)) =
        (author["id"].as_str(), author["avatar"].as_str())
    {
        body["avatar_url"] =
            json!(format!("{}/media/avatars/{id}/{avatar}.png", config.url));
    }
    config
        .client
        .bot(
            Method::POST,
            &format!("/webhooks/{webhook}?thread_id={post}&wait=true"),
            Some(&body),
            None,
        )
        .await
        .map_err(fluxer_error)?;
    Ok(())
}

/// The Fluxer forum with the Praxis forum's name, made if there isn't one
async fn fluxer_forum(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    forum_id: Uuid,
    name: &str,
) -> AppResult<String> {
    if let Some(id) = linked_fluxer_id(database, "channel", forum_id).await? {
        return Ok(id);
    }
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
    let existing = channels
        .as_array()
        .into_iter()
        .flatten()
        .find(|channel| {
            channel["type"] == 15
                && channel["name"].as_str().is_some_and(|candidate| {
                    candidate.eq_ignore_ascii_case(name)
                })
        })
        .and_then(|channel| channel["id"].as_str())
        .map(str::to_owned);
    let id = match existing {
        Some(id) => id,
        None => config
            .client
            .bot(
                Method::POST,
                &format!("/guilds/{}/channels", config.guild_id),
                Some(&json!({ "name": name, "type": 15 })),
                Some("Praxis forum"),
            )
            .await
            .map_err(fluxer_error)?["id"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
    };
    save_link(database, "channel", forum_id, &id).await?;
    Ok(id)
}

/// "id/token" of the bot's webhook in the forum that holds this post
async fn forum_webhook(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    post: &str,
) -> AppResult<String> {
    let thread = config
        .client
        .bot(Method::GET, &format!("/channels/{post}"), None, None)
        .await
        .map_err(fluxer_error)?;
    let forum = thread["parent_id"].as_str().unwrap_or_default().to_owned();
    let key = format!("webhook:{forum}");
    if let Some(saved) =
        get_state(database, &key).await?.filter(|s| !s.is_empty())
    {
        return Ok(saved);
    }
    let webhook = config
        .client
        .bot(
            Method::POST,
            &format!("/channels/{forum}/webhooks"),
            Some(&json!({ "name": "Praxis" })),
            Some("Copies discussions moved to the forum"),
        )
        .await
        .map_err(fluxer_error)?;
    let saved = format!(
        "{}/{}",
        webhook["id"].as_str().unwrap_or_default(),
        webhook["token"].as_str().unwrap_or_default()
    );
    set_state(database, &key, &saved).await?;
    Ok(saved)
}
