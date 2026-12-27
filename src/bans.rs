use std::{net::IpAddr, time::SystemTime};

use anyhow::Result;
use tokio::sync::MutexGuard;
use tracing::info;

use crate::{
    persistence::{ActiveBanRecord, Persistence},
    qbittorrent::QbittorrentClient,
};

pub(crate) enum BanRemoval<'a> {
    Startup,
    Expired,
    All,
    One {
        ip: IpAddr,
        port: u16,
        scope: &'a str,
    },
}

pub(crate) struct BanReconciliation {
    pub(crate) remaining: Vec<ActiveBanRecord>,
    pub(crate) removed_count: usize,
    pub(crate) managed_ip_count: usize,
}

pub(crate) enum ReconcileError {
    Sync(anyhow::Error),
    Store(anyhow::Error),
}

impl From<ReconcileError> for anyhow::Error {
    fn from(error: ReconcileError) -> Self {
        match error {
            ReconcileError::Sync(error) | ReconcileError::Store(error) => error,
        }
    }
}

// Serialize the remote read-modify-write and its database update across polling,
// recovery, and admin requests that share this database.
pub(crate) struct BanMutation<'a> {
    persistence: &'a Persistence,
    qbittorrent: &'a QbittorrentClient,
    _guard: MutexGuard<'a, ()>,
}

impl<'a> BanMutation<'a> {
    pub(crate) async fn lock(
        persistence: &'a Persistence,
        qbittorrent: &'a QbittorrentClient,
    ) -> Self {
        Self {
            persistence,
            qbittorrent,
            _guard: persistence.ban_mutation_lock.lock().await,
        }
    }

    pub(crate) async fn reconcile(
        &self,
        bans: &[ActiveBanRecord],
        removal: BanRemoval<'_>,
        now: SystemTime,
    ) -> Result<BanReconciliation, ReconcileError> {
        let expiry = matches!(removal, BanRemoval::Startup | BanRemoval::Expired);
        let mut remaining = Vec::new();
        let mut removed = Vec::new();
        for ban in bans.iter().filter(|ban| ban.reconciled_at.is_none()) {
            let should_remove = match removal {
                BanRemoval::Startup | BanRemoval::Expired => ban.expires_at <= now,
                BanRemoval::All => true,
                BanRemoval::One { ip, port, scope } => {
                    ban.peer_ip == ip && ban.peer_port == port && ban.scope == scope
                }
            };
            if should_remove {
                removed.push(ban.clone());
            } else if ban.is_active_at(now) {
                remaining.push(ban.clone());
            }
        }

        let removed_count = removed.len();
        let managed_ip_count =
            if removed.is_empty() && !matches!(removal, BanRemoval::Startup | BanRemoval::All) {
                0
            } else {
                let sync = self
                    .qbittorrent
                    .reconcile_bans(&remaining, &removed)
                    .await
                    .map_err(ReconcileError::Sync)?;
                self.persistence
                    .reconcile_active_bans(&removed, now, expiry)
                    .await
                    .map_err(ReconcileError::Store)?;
                if expiry {
                    for ban in &removed {
                        info!(
                            scope = %ban.scope,
                            peer_ip = %ban.peer_ip,
                            peer_port = ban.peer_port,
                            offence_number = ban.offence_number,
                            created_at = %humantime::format_rfc3339_millis(ban.created_at),
                            expires_at = %humantime::format_rfc3339_millis(ban.expires_at),
                            reconciled_at = %humantime::format_rfc3339_millis(now),
                            reason_code = %ban.reason,
                            "peer ban expired"
                        );
                    }
                }
                sync.banned_ips.len()
            };

        Ok(BanReconciliation {
            remaining,
            removed_count,
            managed_ip_count,
        })
    }

    pub(crate) async fn apply(&self, bans: &[ActiveBanRecord]) -> Result<()> {
        let now = SystemTime::now();
        let active = self
            .persistence
            .load_active_bans()
            .await?
            .into_iter()
            .filter(|ban| ban.is_active_at(now))
            .collect::<Vec<_>>();
        self.qbittorrent.apply_peer_bans(bans, &active).await?;
        Ok(())
    }
}
