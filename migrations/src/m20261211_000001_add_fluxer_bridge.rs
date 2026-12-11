use sea_orm::ConnectionTrait;
use sea_orm_migration::prelude::*;

/// Tables for running Praxis beside a Fluxer community: which Praxis users,
/// roles and channels match which Fluxer ones, each proposal's card in
/// Fluxer with the state of applying its change there, and the bot's cursors
#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                r#"
                CREATE TABLE fluxer_links (
                    kind TEXT NOT NULL,
                    praxis_id UUID NOT NULL,
                    fluxer_id TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (kind, praxis_id),
                    UNIQUE (kind, fluxer_id)
                );
                CREATE TABLE fluxer_proposals (
                    poll_id UUID PRIMARY KEY
                        REFERENCES polls (id) ON DELETE CASCADE,
                    channel_id TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    thread_id TEXT,
                    card_hash TEXT NOT NULL DEFAULT '',
                    action_state TEXT,
                    action_error TEXT,
                    action_attempts INT NOT NULL DEFAULT 0,
                    action_next_at TIMESTAMPTZ,
                    action_message_id TEXT,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                );
                CREATE TABLE fluxer_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                "#,
            )
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "DROP TABLE fluxer_state; DROP TABLE fluxer_proposals; \
                 DROP TABLE fluxer_links;",
            )
            .await?;
        Ok(())
    }
}
