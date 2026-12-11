//! The bot's loop: keep Praxis's members in step with the Fluxer community,
//! post and update a card for each proposal, apply passed role changes and
//! send notifications as direct messages

use reqwest::Method;
use sea_orm::{
    prelude::Uuid, ConnectionTrait, DatabaseConnection, TransactionTrait,
};
use serde_json::{json, Value};
use std::{
    collections::{hash_map::DefaultHasher, HashSet},
    hash::{Hash, Hasher},
    sync::Arc,
    time::Duration,
};

use super::{
    announce, client::FluxerError, forum, get_state, internal_error,
    linked_fluxer_id, linked_praxis_id, save_link, set_state, statement,
    FluxerConfig,
};
use crate::{channels, common::AppResult, polls, servers};

/// Members are listed in full, so they're synced less often than cards
const MEMBER_SYNC_EVERY: u64 = 20;

pub(super) async fn run(
    database: DatabaseConnection,
    config: Arc<FluxerConfig>,
) {
    // Cards and messages only cover what happens after the bot first runs,
    // so turning it on doesn't flood the community with old proposals
    if let Err(error) = first_run(&database).await {
        tracing::error!("Fluxer bot couldn't start: {error:?}");
        return;
    }
    let mut interval =
        tokio::time::interval(Duration::from_secs(config.sync_seconds));
    let mut tick: u64 = 0;
    loop {
        interval.tick().await;
        if tick.is_multiple_of(MEMBER_SYNC_EVERY) {
            log("members", sync_members(&database, &config).await);
        }
        log("proposal cards", sync_cards(&database, &config).await);
        log(
            "role changes",
            super::roles::apply(&database, &config).await,
        );
        log(
            "notifications",
            send_notifications(&database, &config).await,
        );
        log(
            "events",
            announce::announce_events(&database, &config).await,
        );
        log("digest", announce::update_digest(&database, &config).await);
        log("forum moves", forum::follow_moves(&database, &config).await);
        tick += 1;
    }
}

fn log(step: &str, result: AppResult<()>) {
    if let Err(error) = result {
        tracing::warn!("Fluxer bot: {step} failed: {error:?}");
    }
}

async fn first_run(database: &DatabaseConnection) -> AppResult<()> {
    if get_state(database, "started_at").await?.is_none() {
        let now = chrono::Utc::now().to_rfc3339();
        set_state(database, "started_at", &now).await?;
        set_state(database, "notifications_after", &now).await?;
    }
    Ok(())
}

pub(super) fn fluxer_error(error: FluxerError) -> crate::common::ApiError {
    internal_error(error)
}

/// Gives every community member a Praxis account in the default server and
/// its channels, so the electorate of each proposal is the community, and
/// removes people who have left the community
async fn sync_members(
    database: &DatabaseConnection,
    config: &FluxerConfig,
) -> AppResult<()> {
    let server_id = servers::default_server_id(database).await?;
    let owner = super::owner_id(config).await.map_err(fluxer_error)?;
    let mut present = HashSet::new();
    let mut after = "0".to_owned();
    loop {
        let page = config
            .client
            .bot(
                Method::GET,
                &format!(
                    "/guilds/{}/members?limit=1000&after={after}",
                    config.guild_id
                ),
                None,
                None,
            )
            .await
            .map_err(fluxer_error)?;
        let members = page.as_array().cloned().unwrap_or_default();
        for member in &members {
            let user = &member["user"];
            let Some(fluxer_id) = user["id"].as_str() else {
                continue;
            };
            after = fluxer_id.to_owned();
            if user["bot"].as_bool() == Some(true) {
                continue;
            }
            present.insert(fluxer_id.to_owned());
            let user_id = super::find_or_create_user(
                database,
                fluxer_id,
                &super::display_name(member),
                owner == fluxer_id,
            )
            .await?;
            if !servers::is_server_member(database, server_id, user_id).await? {
                let transaction =
                    database.begin().await.map_err(internal_error)?;
                if let Err(error) =
                    join_server(&transaction, server_id, user_id).await
                {
                    // A person banned in Praxis stays out
                    tracing::info!(
                        "Fluxer bot: {fluxer_id} not added: {error:?}"
                    );
                    continue;
                }
                transaction.commit().await.map_err(internal_error)?;
            }
        }
        if members.len() < 1000 {
            break;
        }
    }
    if present.is_empty() {
        // Never read an empty or failed listing as everyone leaving
        return Ok(());
    }

    let linked = database
        .query_all(statement(
            "SELECT l.praxis_id, l.fluxer_id FROM fluxer_links l \
             JOIN server_members m ON m.user_id = l.praxis_id \
             WHERE l.kind = 'user' AND m.server_id = $1",
            vec![server_id.into()],
        ))
        .await
        .map_err(internal_error)?;
    let departed: Vec<Uuid> = linked
        .iter()
        .filter_map(|row| {
            let fluxer_id: String = row.try_get("", "fluxer_id").ok()?;
            (!present.contains(&fluxer_id))
                .then(|| row.try_get("", "praxis_id").ok())
                .flatten()
        })
        .collect();
    if !departed.is_empty() {
        let transaction = database.begin().await.map_err(internal_error)?;
        servers::service::remove_server_members_in_transaction(
            &transaction,
            server_id,
            &departed,
        )
        .await?;
        transaction.commit().await.map_err(internal_error)?;
    }
    Ok(())
}

async fn join_server<C: ConnectionTrait>(
    database: &C,
    server_id: Uuid,
    user_id: Uuid,
) -> AppResult<()> {
    servers::add_member_to_server(database, server_id, user_id).await?;
    channels::add_member_to_all_server_channels(database, server_id, user_id)
        .await
}

/// Posts a card and starts a thread for each new proposal, and edits cards
/// as votes come in and proposals close
async fn sync_cards(
    database: &DatabaseConnection,
    config: &FluxerConfig,
) -> AppResult<()> {
    let started_at =
        get_state(database, "started_at").await?.unwrap_or_default();
    let rows = database
        .query_all(statement(
            "SELECT p.id, p.channel_id, c.server_id, c.name AS channel_name, \
                    s.slug, fp.channel_id AS card_channel_id, fp.message_id, \
                    fp.thread_id, fp.card_hash, fp.action_state, fp.action_error \
             FROM polls p \
             JOIN channels c ON c.id = p.channel_id \
             JOIN servers s ON s.id = c.server_id \
             LEFT JOIN fluxer_proposals fp ON fp.poll_id = p.id \
             WHERE p.poll_type = 'proposal' AND p.hidden_at IS NULL \
               AND p.created_at >= $1::timestamptz \
               AND (fp.poll_id IS NULL OR p.stage = 'voting' \
                    OR p.updated_at > fp.updated_at \
                    OR fp.updated_at > now() - interval '1 day') \
             ORDER BY p.created_at",
            vec![started_at.into()],
        ))
        .await
        .map_err(internal_error)?;

    for row in rows {
        let get = |column: &str| {
            row.try_get::<Option<String>>("", column).ok().flatten()
        };
        let poll_id: Uuid = row.try_get("", "id").map_err(internal_error)?;
        let channel_id: Uuid =
            row.try_get("", "channel_id").map_err(internal_error)?;
        let server_id: Uuid =
            row.try_get("", "server_id").map_err(internal_error)?;
        let channel_name: String =
            row.try_get("", "channel_name").map_err(internal_error)?;
        let slug: String = row.try_get("", "slug").map_err(internal_error)?;

        let poll = polls::service::get_poll_response(
            database, server_id, channel_id, poll_id, None,
        )
        .await?;
        let poll = serde_json::to_value(poll).map_err(internal_error)?;
        let link = format!("{}/s/{slug}/c/{channel_id}", config.public_url);
        let embed = card(
            &poll,
            &link,
            get("action_state").as_deref(),
            get("action_error").as_deref(),
        );
        let hash = hash_of(&embed);

        match (get("message_id"), get("card_channel_id")) {
            (Some(message_id), Some(card_channel)) => {
                if get("card_hash").as_deref() != Some(hash.as_str()) {
                    config
                        .client
                        .bot(
                            Method::PATCH,
                            &format!("/channels/{card_channel}/messages/{message_id}"),
                            Some(&json!({ "embeds": [embed] })),
                            None,
                        )
                        .await
                        .map_err(fluxer_error)?;
                }
                if get("thread_id").is_none() && poll["stage"] == "voting" {
                    start_thread(
                        database,
                        config,
                        poll_id,
                        &card_channel,
                        &message_id,
                        &poll,
                    )
                    .await?;
                }
                database
                    .execute(statement(
                        "UPDATE fluxer_proposals SET card_hash = $2, updated_at = now() \
                         WHERE poll_id = $1",
                        vec![poll_id.into(), hash.into()],
                    ))
                    .await
                    .map_err(internal_error)?;
            }
            _ => {
                let card_channel =
                    fluxer_channel(database, config, channel_id, &channel_name)
                        .await?;
                // The nonce makes a retried send return the first message
                let nonce: String =
                    poll_id.simple().to_string().chars().take(25).collect();
                let message = config
                    .client
                    .bot(
                        Method::POST,
                        &format!("/channels/{card_channel}/messages"),
                        Some(&json!({ "embeds": [embed], "nonce": nonce })),
                        None,
                    )
                    .await
                    .map_err(fluxer_error)?;
                let message_id =
                    message["id"].as_str().unwrap_or_default().to_owned();
                database
                    .execute(statement(
                        "INSERT INTO fluxer_proposals (poll_id, channel_id, message_id, card_hash) \
                         VALUES ($1, $2, $3, $4) ON CONFLICT (poll_id) DO NOTHING",
                        vec![poll_id.into(), card_channel.clone().into(), message_id.clone().into(), hash.into()],
                    ))
                    .await
                    .map_err(internal_error)?;
                start_thread(
                    database,
                    config,
                    poll_id,
                    &card_channel,
                    &message_id,
                    &poll,
                )
                .await?;
            }
        }
    }
    Ok(())
}

async fn start_thread(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    poll_id: Uuid,
    channel: &str,
    message_id: &str,
    poll: &Value,
) -> AppResult<()> {
    let name: String = title(poll).chars().take(90).collect();
    let thread = match config
        .client
        .bot(
            Method::POST,
            &format!("/channels/{channel}/messages/{message_id}/threads"),
            Some(&json!({ "name": name })),
            None,
        )
        .await
    {
        // A voice channel's chat has no threads: posts go to the chat itself
        Err(FluxerError::Refused(message))
            if message.contains("INVALID_CHANNEL_TYPE") =>
        {
            json!({ "id": channel })
        }
        other => other.map_err(fluxer_error)?,
    };
    if let Some(thread_id) = thread["id"].as_str() {
        database
            .execute(statement(
                "UPDATE fluxer_proposals SET thread_id = $2 WHERE poll_id = $1",
                vec![poll_id.into(), thread_id.into()],
            ))
            .await
            .map_err(internal_error)?;
    }
    Ok(())
}

/// The Fluxer channel for a Praxis channel: the text or voice channel with
/// the same name (a voice channel's chat, for decisions during a call), or
/// else the community's first text channel
pub(super) async fn fluxer_channel(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    channel_id: Uuid,
    name: &str,
) -> AppResult<String> {
    if let Some(id) = linked_fluxer_id(database, "channel", channel_id).await? {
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
    let mut all: Vec<&Value> = channels
        .as_array()
        .map(|all| all.iter().collect())
        .unwrap_or_default();
    all.sort_by_key(|channel| channel["position"].as_i64().unwrap_or(0));
    // A text channel wins over a voice channel of the same name, since a new
    // community has both a "general" and a "General"
    let named = |kind: i64| {
        all.iter().find(|channel| {
            channel["type"] == kind
                && channel["name"].as_str().is_some_and(|candidate| {
                    candidate.eq_ignore_ascii_case(name)
                })
        })
    };
    let chosen = named(0)
        .or_else(|| named(2))
        .or_else(|| all.iter().find(|channel| channel["type"] == 0))
        .and_then(|channel| channel["id"].as_str())
        .ok_or_else(|| internal_error("the community has no text channel"))?
        .to_owned();
    save_link(database, "channel", channel_id, &chosen).await?;
    Ok(chosen)
}

pub(super) fn title(poll: &Value) -> String {
    poll["body"]
        .as_str()
        .and_then(|body| body.lines().find(|line| !line.trim().is_empty()))
        .map(|line| line.trim().trim_start_matches('#').trim().to_owned())
        .filter(|line| !line.is_empty())
        .unwrap_or_else(|| "Proposal".to_owned())
}

pub(super) fn hash_of(value: &Value) -> String {
    let mut hasher = DefaultHasher::new();
    value.to_string().hash(&mut hasher);
    hasher.finish().to_string()
}

/// A proposal's card as it stands, with its hash and title
pub(super) async fn card_for(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    poll_id: Uuid,
) -> AppResult<(Value, String, String)> {
    let row = database
        .query_one(statement(
            "SELECT p.channel_id, c.server_id, s.slug, fp.action_state, fp.action_error \
             FROM polls p JOIN channels c ON c.id = p.channel_id \
             JOIN servers s ON s.id = c.server_id \
             LEFT JOIN fluxer_proposals fp ON fp.poll_id = p.id WHERE p.id = $1",
            vec![poll_id.into()],
        ))
        .await
        .map_err(internal_error)?
        .ok_or_else(|| internal_error("the proposal is gone"))?;
    let channel_id: Uuid =
        row.try_get("", "channel_id").map_err(internal_error)?;
    let server_id: Uuid =
        row.try_get("", "server_id").map_err(internal_error)?;
    let slug: String = row.try_get("", "slug").map_err(internal_error)?;
    let get =
        |column: &str| row.try_get::<Option<String>>("", column).ok().flatten();
    let poll = polls::service::get_poll_response(
        database, server_id, channel_id, poll_id, None,
    )
    .await?;
    let poll = serde_json::to_value(poll).map_err(internal_error)?;
    let link = format!("{}/s/{slug}/c/{channel_id}", config.public_url);
    let embed = card(
        &poll,
        &link,
        get("action_state").as_deref(),
        get("action_error").as_deref(),
    );
    let hash = hash_of(&embed);
    Ok((embed, hash, title(&poll)))
}

fn card(
    poll: &Value,
    link: &str,
    action_state: Option<&str>,
    action_error: Option<&str>,
) -> Value {
    let body = poll["body"].as_str().unwrap_or_default();
    let title_text = title(poll);
    let rest: String = body
        .trim()
        .strip_prefix(title_text.as_str())
        .unwrap_or(body)
        .trim()
        .chars()
        .take(1500)
        .collect();
    let description = format!("{rest}\n\n[Vote in Praxis]({link})")
        .trim()
        .to_owned();

    let mut counts = [0usize; 4];
    for vote in poll["votes"].as_array().into_iter().flatten() {
        match vote["voteType"].as_str() {
            Some("agree") => counts[0] += 1,
            Some("disagree") => counts[1] += 1,
            Some("abstain") => counts[2] += 1,
            Some("block") => counts[3] += 1,
            _ => {}
        }
    }
    let mut votes = format!(
        "{} agree, {} disagree, {} abstain",
        counts[0], counts[1], counts[2]
    );
    if counts[3] > 0 {
        votes.push_str(&format!(", {} block", counts[3]));
    }
    votes.push_str(&format!(" of {}", poll["memberCount"]));

    let (status, color) = match poll["stage"].as_str() {
        Some("ratified") => ("Passed".to_owned(), 0x16A34A),
        Some("closed") => ("Closed without passing".to_owned(), 0x64748B),
        Some("revision") => ("In revision".to_owned(), 0xD97706),
        _ => match poll["config"]["closingAt"].as_str() {
            Some(closing) => {
                (format!("Voting until {}", short_time(closing)), 0x2563EB)
            }
            None => ("Voting".to_owned(), 0x2563EB),
        },
    };
    let mut fields = vec![
        json!({ "name": "Votes", "value": votes, "inline": true }),
        json!({ "name": "Status", "value": status, "inline": true }),
    ];
    if let Some(change) = change_line(poll, action_state, action_error) {
        fields.push(json!({ "name": "Change", "value": change }));
    }

    json!({
        "title": title_text.chars().take(250).collect::<String>(),
        "url": link,
        "description": description,
        "color": color,
        "author": { "name": poll["user"]["displayName"].as_str()
            .or(poll["user"]["name"].as_str()).unwrap_or("Member") },
        "fields": fields,
    })
}

fn change_line(
    poll: &Value,
    state: Option<&str>,
    error: Option<&str>,
) -> Option<String> {
    let action = &poll["action"];
    let label = match action["actionType"].as_str()? {
        "create-role" => format!(
            "Create the role {}",
            action["serverRole"]["name"].as_str().unwrap_or("")
        ),
        "change-role" => "Change a role".to_owned(),
        "change-settings" => "Change server settings".to_owned(),
        "plan-event" => "Plan an event".to_owned(),
        _ => return None,
    };
    let outcome = match state {
        Some("applied") => " (done in Fluxer)".to_owned(),
        Some("praxis-only") => " (in Praxis only)".to_owned(),
        Some("pending") => " (applying in Fluxer)".to_owned(),
        Some("failed") => format!(
            " (couldn't apply in Fluxer: {})",
            error
                .unwrap_or("unknown error")
                .chars()
                .take(200)
                .collect::<String>()
        ),
        _ => String::new(),
    };
    Some(format!("{}{outcome}", label.trim()))
}

pub(super) fn short_time(rfc3339: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(rfc3339)
        .map(|time| time.format("%-d %b, %H:%M UTC").to_string())
        .unwrap_or_else(|_| rfc3339.to_owned())
}

/// Sends Praxis notifications about decisions and roles as direct messages.
/// New proposals and events aren't sent, since the channel announces them
async fn send_notifications(
    database: &DatabaseConnection,
    config: &FluxerConfig,
) -> AppResult<()> {
    let after = get_state(database, "notifications_after")
        .await?
        .unwrap_or_default();
    let rows = database
        .query_all(statement(
            "SELECT n.kind::text AS kind, n.created_at, n.server_id, n.channel_id, \
                    n.poll_id, r.name AS role_name, s.slug, l.fluxer_id \
             FROM notifications n \
             JOIN fluxer_links l ON l.kind = 'user' AND l.praxis_id = n.recipient_user_id \
             JOIN servers s ON s.id = n.server_id \
             LEFT JOIN server_roles r ON r.id = n.server_role_id \
             WHERE n.created_at > $1::timestamptz \
               AND n.kind IN ('proposal_ratified', 'proposal_closed', \
                              'server_role_granted') \
             ORDER BY n.created_at LIMIT 100",
            vec![after.into()],
        ))
        .await
        .map_err(internal_error)?;

    for row in rows {
        let get = |column: &str| {
            row.try_get::<Option<String>>("", column).ok().flatten()
        };
        let created_at: chrono::DateTime<chrono::FixedOffset> =
            row.try_get("", "created_at").map_err(internal_error)?;
        let server_id: Uuid =
            row.try_get("", "server_id").map_err(internal_error)?;
        let channel_id: Option<Uuid> =
            row.try_get("", "channel_id").map_err(internal_error)?;
        let poll_id: Option<Uuid> =
            row.try_get("", "poll_id").map_err(internal_error)?;
        let slug = get("slug").unwrap_or_default();
        let server_link = format!("{}/s/{slug}", config.public_url);

        let proposal = match (poll_id, channel_id) {
            (Some(poll_id), Some(channel_id)) => {
                let poll = polls::service::get_poll_response(
                    database, server_id, channel_id, poll_id, None,
                )
                .await
                .ok()
                .and_then(|poll| serde_json::to_value(poll).ok());
                poll.map(|poll| {
                    (title(&poll), format!("{server_link}/c/{channel_id}"))
                })
            }
            _ => None,
        };
        let text = match (get("kind").as_deref(), proposal) {
            (Some("proposal_ratified"), Some((title, link))) => {
                format!("Passed: **{title}**\n{link}")
            }
            (Some("proposal_closed"), Some((title, link))) => {
                format!("Closed without passing: **{title}**\n{link}")
            }
            (Some("server_role_granted"), _) => format!(
                "You now have the role **{}**.",
                get("role_name").unwrap_or_default()
            ),
            _ => String::new(),
        };

        if !text.is_empty() {
            if let Some(fluxer_id) = get("fluxer_id") {
                match direct_message(database, config, &fluxer_id, &text).await
                {
                    Ok(()) | Err(FluxerError::Refused(_)) => {}
                    // Try again next round, from this notification
                    Err(error) => return Err(fluxer_error(error)),
                }
            }
        }
        set_state(database, "notifications_after", &created_at.to_rfc3339())
            .await?;
    }
    Ok(())
}

async fn direct_message(
    database: &DatabaseConnection,
    config: &FluxerConfig,
    fluxer_user_id: &str,
    text: &str,
) -> Result<(), FluxerError> {
    let praxis_id = linked_praxis_id(database, "user", fluxer_user_id)
        .await
        .ok()
        .flatten();
    let cached = match praxis_id {
        Some(id) => linked_fluxer_id(database, "dm", id).await.ok().flatten(),
        None => None,
    };
    let channel = match cached {
        Some(channel) => channel,
        None => {
            let channel = config
                .client
                .bot(
                    Method::POST,
                    "/users/@me/channels",
                    Some(&json!({ "recipient_id": fluxer_user_id })),
                    None,
                )
                .await?;
            let channel = channel["id"].as_str().unwrap_or_default().to_owned();
            if let Some(id) = praxis_id {
                let _ = save_link(database, "dm", id, &channel).await;
            }
            channel
        }
    };
    config
        .client
        .bot(
            Method::POST,
            &format!("/channels/{channel}/messages"),
            Some(&json!({ "content": text })),
            None,
        )
        .await
        .map(|_| ())
}
