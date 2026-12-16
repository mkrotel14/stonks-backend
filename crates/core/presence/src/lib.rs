#[macro_use]
extern crate log;

use once_cell::sync::Lazy;
use rand::Rng;
use redis_kiss::{AsyncCommands, Conn, get_connection, redis};
use std::collections::{HashMap, HashSet};

pub static REGION_ID: Lazy<u16> = Lazy::new(|| {
    std::env::var("REGION_ID")
        .unwrap_or_else(|_| "0".to_string())
        .parse()
        .unwrap()
});

pub static REGION_KEY: Lazy<String> = Lazy::new(|| format!("region{}", &*REGION_ID));
pub static ONLINE_SET: &str = "online";

pub const MOBILE_FLAG: u8 = 0b1;
const FLAG_BITS: u32 = MOBILE_FLAG as u32;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SessionPresence {
    #[default]
    Offline,
    Online {
        mobile_only: bool,
        auto_away: bool,
    },
}

impl SessionPresence {
    fn from_sessions(sessions: &[String], idle_count: usize) -> Self {
        if sessions.is_empty() {
            return Self::Offline;
        }
        Self::Online {
            mobile_only: sessions.iter().all(|session| {
                session
                    .parse::<u32>()
                    .is_ok_and(|id| id & u32::from(MOBILE_FLAG) != 0)
            }),
            auto_away: idle_count == sessions.len(),
        }
    }

    pub fn is_online(self) -> bool {
        self != Self::Offline
    }

    pub fn is_mobile(self) -> bool {
        matches!(
            self,
            Self::Online {
                mobile_only: true,
                ..
            }
        )
    }

    pub fn is_auto_away(self) -> bool {
        matches!(
            self,
            Self::Online {
                auto_away: true,
                ..
            }
        )
    }
}

fn session_key(user_id: &str) -> String {
    format!("sessions:{user_id}")
}

fn idle_key(user_id: &str) -> String {
    format!("idle_sessions:{user_id}")
}

// Read both snapshots and update the presence indexes atomically, including when
// two sockets for the same user connect or disconnect on different gateways.
const UPDATE_SESSION: &str = r#"
local function snapshot()
    return {redis.call('SMEMBERS', KEYS[1]), #redis.call('SINTER', KEYS[1], KEYS[2])}
end

local op, user, id = ARGV[1], ARGV[2], ARGV[3]
local member = user .. ':' .. id
local connected = redis.call('SISMEMBER', KEYS[1], id) == 1
if op == 'add' and connected then return false end
if op == 'idle' or op == 'active' then
    if not connected or redis.call('SISMEMBER', KEYS[4], member) == 0 then return false end
    local idle = redis.call('SISMEMBER', KEYS[2], id) == 1
    if idle == (op == 'idle') then return false end
end

local before = snapshot()
if op == 'add' then
    redis.call('SREM', KEYS[2], id)
    redis.call('SADD', KEYS[1], id)
    redis.call('SADD', KEYS[3], user)
    redis.call('SADD', KEYS[4], member)
elseif op == 'remove' then
    redis.call('SREM', KEYS[1], id)
    redis.call('SREM', KEYS[2], id)
    redis.call('SREM', KEYS[4], member)
    if redis.call('SCARD', KEYS[1]) == 0 then
        redis.call('SREM', KEYS[3], user)
        redis.call('DEL', KEYS[2])
    end
elseif op == 'idle' then
    redis.call('SADD', KEYS[2], id)
elseif op == 'active' then
    redis.call('SREM', KEYS[2], id)
end
return {before, snapshot()}
"#;

async fn update_session(
    conn: &mut Conn,
    user_id: &str,
    session_id: u32,
    region: &str,
    operation: &str,
) -> redis::RedisResult<Option<bool>> {
    type Snapshot = (Vec<String>, usize);
    let snapshots: Option<(Snapshot, Snapshot)> = redis::cmd("EVAL")
        .arg(UPDATE_SESSION)
        .arg(4)
        .arg(session_key(user_id))
        .arg(idle_key(user_id))
        .arg(ONLINE_SET)
        .arg(region)
        .arg(operation)
        .arg(user_id)
        .arg(session_id)
        .query_async(&mut **conn)
        .await?;
    Ok(
        snapshots.map(|((before, before_idle), (after, after_idle))| {
            SessionPresence::from_sessions(&before, before_idle)
                != SessionPresence::from_sessions(&after, after_idle)
        }),
    )
}

/// Register a connection, returning its session id and whether aggregate presence changed.
pub async fn create_session(user_id: &str, flags: u8) -> Option<(u32, bool)> {
    let mut conn = get_connection()
        .await
        .map_err(|err| {
            warn!("Could not connect to Redis to create a presence session: {err:?}");
        })
        .ok()?;

    for _ in 0..3 {
        let session_id =
            (rand::thread_rng().r#gen::<u32>() & !FLAG_BITS) | (u32::from(flags) & FLAG_BITS);
        match update_session(&mut conn, user_id, session_id, &REGION_KEY, "add").await {
            Ok(Some(changed)) => return Some((session_id, changed)),
            Ok(None) => continue, // Session id collision.
            Err(err) => {
                warn!("Could not create a presence session: {err}");
                return None;
            }
        }
    }
    warn!("Could not allocate a unique presence session id");
    None
}

/// Remove a connection, returning whether aggregate presence changed.
pub async fn delete_session(user_id: &str, session_id: u32) -> bool {
    if let Ok(mut conn) = get_connection().await {
        match update_session(&mut conn, user_id, session_id, &REGION_KEY, "remove").await {
            Ok(changed) => return changed.unwrap_or(false),
            Err(err) => warn!("Could not delete a presence session: {err}"),
        }
    } else {
        warn!("Could not connect to Redis to delete a presence session");
    }
    false
}

/// Set one connection idle or active, returning whether aggregate presence changed.
pub async fn set_session_idle(user_id: &str, session_id: u32, idle: bool) -> bool {
    let operation = if idle { "idle" } else { "active" };
    if let Ok(mut conn) = get_connection().await {
        match update_session(&mut conn, user_id, session_id, &REGION_KEY, operation).await {
            Ok(changed) => return changed.unwrap_or(false),
            Err(err) => warn!("Could not update presence session: {err}"),
        }
    } else {
        warn!("Could not connect to Redis to update a presence session");
    }
    false
}

fn presence_reads<'a>(user_ids: impl IntoIterator<Item = &'a str>) -> redis::Pipeline {
    let mut pipe = redis::pipe();
    // The connected and idle sets must be read from the same snapshot. Ignore
    // any stray idle entries left by a gateway that doesn't track idle state.
    pipe.atomic();
    for id in user_ids {
        let sessions = session_key(id);
        pipe.smembers(&sessions).sinter(&[sessions, idle_key(id)]);
    }
    pipe
}

/// Read aggregate presence for one user. An unavailable read is not offline.
pub async fn get_presence(user_id: &str) -> Option<SessionPresence> {
    let mut conn = get_connection().await.ok()?;
    let (sessions, idle): (Vec<String>, Vec<String>) = presence_reads([user_id])
        .query_async(&mut *conn)
        .await
        .ok()?;
    Some(SessionPresence::from_sessions(&sessions, idle.len()))
}

/// Read aggregate presence for known users with bounded Redis pipelines.
pub async fn get_presences(user_ids: &[String]) -> HashMap<&str, SessionPresence> {
    let mut presences = HashMap::new();
    if user_ids.is_empty() {
        return presences;
    }
    if let Ok(mut conn) = get_connection().await {
        for ids in user_ids.chunks(256) {
            let pipe = presence_reads(ids.iter().map(String::as_str));
            let snapshots: Vec<Vec<String>> = match pipe.query_async(&mut *conn).await {
                Ok(sessions) => sessions,
                Err(err) => {
                    warn!("Could not read a batch of presence sessions: {err}");
                    continue;
                }
            };
            presences.extend(
                ids.iter()
                    .zip(snapshots.chunks_exact(2))
                    .map(|(id, snapshot)| {
                        (
                            id.as_str(),
                            SessionPresence::from_sessions(&snapshot[0], snapshot[1].len()),
                        )
                    }),
            );
        }
    }
    presences
}

/// Check whether a given user ID is online
pub async fn is_online(user_id: &str) -> bool {
    if let Ok(mut conn) = get_connection().await {
        conn.exists(session_key(user_id)).await.unwrap_or(false)
    } else {
        false
    }
}

/// Check whether a set of users is online, returns a set of the online user IDs
#[cfg(feature = "redis-is-patched")]
pub async fn filter_online(user_ids: &'_ [String]) -> HashSet<String> {
    // Ignore empty list immediately, to save time.
    let mut set = HashSet::new();
    if user_ids.is_empty() {
        return set;
    }

    // We need to handle a special case where only one is present
    // as for some reason or another, Redis does not like us sending
    // a list of just one ID to the server.
    if user_ids.len() == 1 {
        if is_online(&user_ids[0]).await {
            set.insert(user_ids[0].to_string());
        }

        return set;
    }

    // Otherwise, go ahead as normal.
    if let Ok(mut conn) = get_connection().await {
        // Ok so, if this breaks, that means we've lost the Redis patch which adds SMISMEMBER
        // Currently it's patched in through a forked repository, investigate what happen to it
        let data: Vec<bool> = conn
            .smismember(ONLINE_SET, user_ids)
            .await
            .expect("this shouldn't happen, please read this code! presence/mod.rs");

        if data.is_empty() {
            return set;
        }

        // We filter known values to figure out who is online.
        for i in 0..user_ids.len() {
            if data[i] {
                set.insert(user_ids[i].to_string());
            }
        }
    }

    set
}

/// Check whether a set of users is online, returns a set of the online user IDs
#[cfg(not(feature = "redis-is-patched"))]
pub async fn filter_online(user_ids: &'_ [String]) -> HashSet<String> {
    if user_ids.is_empty() {
        HashSet::new()
    } else if let Ok(mut conn) = get_connection().await {
        let members: Vec<String> = conn.smembers(ONLINE_SET).await.unwrap_or_default();
        let members: HashSet<&String> = members.iter().collect();
        let user_ids: HashSet<&String> = user_ids.iter().collect();

        members
            .intersection(&user_ids)
            .map(|x| x.to_string())
            .collect()
    } else {
        HashSet::new()
    }
}

/// Reset stale presence data and return users whose aggregate presence changed.
pub async fn clear_region(region_id: Option<&str>) -> HashSet<String> {
    let mut changed_users = HashSet::new();
    let region_id = region_id.unwrap_or(&*REGION_KEY);
    let mut conn = get_connection().await.expect(
        "Failed to connect to Redis. Check that it is running and that \
        `database.redis` in Revolt.toml (or REDIS_URI) points to it",
    );

    let sessions: Vec<String> = conn
        .smembers(region_id)
        .await
        .expect("read region sessions");
    if !sessions.is_empty() {
        info!(
            "Cleaning up {} sessions, this may take a while...",
            sessions.len()
        );

        for session in sessions {
            if let Some((user_id, session_id)) = session.split_once(':') {
                if let Ok(session_id) = session_id.parse() {
                    match update_session(&mut conn, user_id, session_id, region_id, "remove").await
                    {
                        Ok(Some(true)) => {
                            changed_users.insert(user_id.to_owned());
                        }
                        Ok(_) => {}
                        Err(err) => warn!("Could not clear a stale presence session: {err}"),
                    }
                    continue;
                }
            }
            let _: redis::RedisResult<()> = conn.srem(region_id, session).await;
        }

        info!("Clean up complete.");
    }
    changed_users
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_requires_every_session_to_have_the_mobile_flag() {
        for (sessions, mobile) in [
            (&[][..], false),
            (&["1", "4294967295"][..], true),
            (&["2"][..], false),
            (&["1", "2"][..], false),
            (&["1", "invalid"][..], false),
        ] {
            let sessions: Vec<_> = sessions.iter().map(ToString::to_string).collect();
            for idle_count in 0..=sessions.len() {
                let presence = SessionPresence::from_sessions(&sessions, idle_count);
                assert_eq!(presence.is_online(), !sessions.is_empty());
                assert_eq!(presence.is_mobile(), mobile);
                assert_eq!(
                    presence.is_auto_away(),
                    !sessions.is_empty() && idle_count == sessions.len()
                );
            }
        }
    }

    #[tokio::test]
    async fn redis_presence_sessions() {
        revolt_config::config().await;
        // Redis connections in the global pool must share a live Tokio runtime.
        tracks_mobile_desktop_and_offline_transitions().await;
        tracks_idle_across_all_connected_sessions().await;
        region_cleanup_removes_idle_without_affecting_other_regions().await;
        concurrent_session_updates_report_only_one_aggregate_transition().await;
    }

    const MOBILE: SessionPresence = SessionPresence::Online {
        mobile_only: true,
        auto_away: false,
    };
    const DESKTOP: SessionPresence = SessionPresence::Online {
        mobile_only: false,
        auto_away: false,
    };
    const MOBILE_AWAY: SessionPresence = SessionPresence::Online {
        mobile_only: true,
        auto_away: true,
    };
    const DESKTOP_AWAY: SessionPresence = SessionPresence::Online {
        mobile_only: false,
        auto_away: true,
    };

    async fn tracks_mobile_desktop_and_offline_transitions() {
        use SessionPresence::Offline;
        let [user, other] =
            std::array::from_fn(|_| format!("presence-test-{}", rand::random::<u64>()));
        let ids = [user.clone(), other.clone()];

        let (first_mobile, changed) = create_session(&user, MOBILE_FLAG).await.unwrap();
        assert!(changed);
        assert_eq!(first_mobile as u8 & MOBILE_FLAG, MOBILE_FLAG);
        assert_eq!(get_presence(&user).await, Some(MOBILE));
        let presences = get_presences(&ids).await;
        assert_eq!(presences.get(user.as_str()), Some(&MOBILE));
        assert_eq!(presences.get(other.as_str()), Some(&Offline));

        let (second_mobile, changed) = create_session(&user, MOBILE_FLAG).await.unwrap();
        assert!(!changed);
        let (desktop, changed) = create_session(&user, 0).await.unwrap();
        assert!(changed);
        assert_eq!(desktop as u8 & MOBILE_FLAG, 0);
        assert_eq!(get_presence(&user).await, Some(DESKTOP));

        assert!(!delete_session(&user, first_mobile).await);
        assert!(delete_session(&user, desktop).await);
        assert_eq!(get_presence(&user).await, Some(MOBILE));
        assert!(!delete_session(&user, desktop).await);
        assert!(is_online(&user).await);
        assert!(filter_online(&ids).await.contains(&user));

        assert!(delete_session(&user, second_mobile).await);
        assert_eq!(get_presence(&user).await, Some(Offline));
        assert!(!is_online(&user).await);
        assert!(!filter_online(&ids).await.contains(&user));
        assert!(!delete_session(&user, second_mobile).await);
    }

    async fn tracks_idle_across_all_connected_sessions() {
        let user = format!("presence-test-{}", rand::random::<u64>());
        let (desktop, true) = create_session(&user, 0).await.unwrap() else {
            panic!("expected online transition");
        };
        assert!(!set_session_idle(&user, desktop, false).await);
        assert!(set_session_idle(&user, desktop, true).await);
        assert!(!set_session_idle(&user, desktop, true).await);
        assert_eq!(get_presence(&user).await, Some(DESKTOP_AWAY));

        // A fresh mobile or unrecognized client counts as active before it says anything.
        let (mobile, true) = create_session(&user, MOBILE_FLAG).await.unwrap() else {
            panic!("expected away to clear on connect");
        };
        assert_eq!(get_presence(&user).await, Some(DESKTOP));
        assert!(set_session_idle(&user, mobile, true).await);
        assert_eq!(get_presence(&user).await, Some(DESKTOP_AWAY));

        let (legacy, true) = create_session(&user, 0).await.unwrap() else {
            panic!("expected away to clear on connect");
        };
        // A stray entry must not make up for a connected socket that's active.
        let mut conn = get_connection().await.unwrap();
        let stale = if mobile == u32::MAX {
            mobile - 2
        } else {
            u32::MAX
        };
        let _: () = conn.sadd(idle_key(&user), stale).await.unwrap();
        assert_eq!(get_presence(&user).await, Some(DESKTOP));
        assert!(delete_session(&user, legacy).await);
        assert_eq!(get_presence(&user).await, Some(DESKTOP_AWAY));
        assert!(!set_session_idle(&user, legacy, true).await);

        assert!(set_session_idle(&user, desktop, false).await);
        assert!(delete_session(&user, desktop).await);
        assert_eq!(get_presence(&user).await, Some(MOBILE_AWAY));
        assert!(delete_session(&user, mobile).await);
        assert!(!conn.exists::<_, bool>(idle_key(&user)).await.unwrap());
        assert_eq!(get_presence(&user).await, Some(SessionPresence::Offline));
    }

    async fn region_cleanup_removes_idle_without_affecting_other_regions() {
        let user = format!("presence-test-{}", rand::random::<u64>());
        let stale_region = format!("region-test-{}", rand::random::<u64>());
        let (mobile, _) = create_session(&user, MOBILE_FLAG).await.unwrap();
        assert!(set_session_idle(&user, mobile, true).await);
        let mut conn = get_connection().await.unwrap();
        for id in [2, 4] {
            assert_eq!(
                update_session(&mut conn, &user, id, &stale_region, "add")
                    .await
                    .unwrap(),
                Some(id == 2)
            );
        }
        assert_eq!(
            update_session(&mut conn, &user, 2, &stale_region, "idle")
                .await
                .unwrap(),
            Some(false)
        );
        assert_eq!(get_presence(&user).await, Some(DESKTOP));
        assert_eq!(
            clear_region(Some(&stale_region)).await,
            HashSet::from([user.clone()])
        );
        assert_eq!(get_presence(&user).await, Some(MOBILE_AWAY));
        assert_eq!(
            conn.smembers::<_, Vec<u32>>(idle_key(&user)).await.unwrap(),
            [mobile]
        );
        assert!(clear_region(Some(&stale_region)).await.is_empty());
        assert!(delete_session(&user, mobile).await);
    }

    async fn concurrent_session_updates_report_only_one_aggregate_transition() {
        let user = format!("presence-test-{}", rand::random::<u64>());
        let (a, b) = tokio::join!(
            create_session(&user, MOBILE_FLAG),
            create_session(&user, MOBILE_FLAG)
        );
        let (a, a_changed) = a.unwrap();
        let (b, b_changed) = b.unwrap();
        assert_ne!(a, b);
        assert_ne!(a_changed, b_changed);
        let (a_idle, b_idle) = tokio::join!(
            set_session_idle(&user, a, true),
            set_session_idle(&user, b, true)
        );
        assert_ne!(a_idle, b_idle);
        assert_eq!(get_presence(&user).await, Some(MOBILE_AWAY));
        let (a_active, b_active) = tokio::join!(
            set_session_idle(&user, a, false),
            set_session_idle(&user, b, false)
        );
        assert_ne!(a_active, b_active);
        assert_eq!(get_presence(&user).await, Some(MOBILE));
        let (a_changed, b_changed) =
            tokio::join!(delete_session(&user, a), delete_session(&user, b));
        assert_ne!(a_changed, b_changed);
        assert_eq!(get_presence(&user).await, Some(SessionPresence::Offline));
    }
}
