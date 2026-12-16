use std::collections::{HashMap, HashSet};

use futures::future::join_all;
use revolt_database::{
    Channel, Database, Member, MemberCompositeKey, Relationship, RelationshipStatus,
    events::client::{EventV1, ReadyPayloadFields},
    util::permissions::DatabasePermissionQuery,
    voice::{UserVoiceChannel, get_channel_voice_state},
};
use revolt_models::v0;
use revolt_permissions::{ChannelPermission, calculate_channel_permissions};
use revolt_presence::get_presences;
use revolt_result::Result;

use super::state::{Cache, State};

/// Cache Manager
impl Cache {
    /// Check whether the current user can view a channel
    pub async fn can_view_channel(&self, db: &Database, channel: &Channel) -> bool {
        #[allow(deprecated)]
        match &channel {
            Channel::TextChannel { server, .. } => {
                let member = self.members.get(server);
                let server = self.servers.get(server);
                let mut query =
                    DatabasePermissionQuery::new(db, self.users.get(&self.user_id).unwrap())
                        .channel(channel);
                // let mut perms = perms(self.users.get(&self.user_id).unwrap()).channel(channel);

                if let Some(member) = member {
                    query = query.member(member);
                }

                if let Some(server) = server {
                    query = query.server(server);
                }

                calculate_channel_permissions(&mut query)
                    .await
                    .has_channel_permission(ChannelPermission::ViewChannel)
            }
            _ => true,
        }
    }

    /// Filter a given vector of channels to only include the ones we can access
    pub async fn filter_accessible_channels(
        &self,
        db: &Database,
        channels: Vec<Channel>,
    ) -> Vec<Channel> {
        let mut viewable_channels = vec![];
        for channel in channels {
            if self.can_view_channel(db, &channel).await {
                viewable_channels.push(channel);
            }
        }

        viewable_channels
    }

    /// Check whether we can subscribe to another user
    pub fn can_subscribe_to_user(&self, user_id: &str) -> bool {
        if let Some(user) = self.users.get(&self.user_id) {
            match user.relationship_with(user_id) {
                RelationshipStatus::Friend
                | RelationshipStatus::Incoming
                | RelationshipStatus::Outgoing
                | RelationshipStatus::User => true,
                _ => {
                    let user_id = &user_id.to_string();
                    for channel in self.channels.values() {
                        match channel {
                            Channel::DirectMessage { recipients, .. }
                            | Channel::Group { recipients, .. } => {
                                if recipients.contains(user_id) {
                                    return true;
                                }
                            }
                            _ => {}
                        }
                    }

                    false
                }
            }
        } else {
            false
        }
    }
}

/// State Manager
impl State {
    /// Generate a Ready packet for the current user
    pub async fn generate_ready_payload(
        &mut self,
        db: &Database,
        fields: &ReadyPayloadFields,
    ) -> Result<EventV1> {
        let user = self.clone_user();
        self.cache.is_bot = user.bot.is_some();

        // Fetch pending policy changes.
        let policy_changes = if user.bot.is_some() || !fields.policy_changes {
            None
        } else {
            Some(
                db.fetch_policy_changes()
                    .await?
                    .into_iter()
                    .filter(|policy| policy.created_time > user.last_acknowledged_policy_change)
                    .map(Into::into)
                    .collect(),
            )
        };

        // Find all relationships to the user.
        let mut user_ids: HashSet<String> = user
            .relations
            .as_ref()
            .map(|arr| arr.iter().map(|x| x.id.to_string()).collect())
            .unwrap_or_default();

        // Fetch all memberships with their corresponding servers.
        let mut members: Vec<Member> = db.fetch_all_memberships(&user.id).await?;

        let server_ids: Vec<String> = members.iter().map(|x| x.id.server.clone()).collect();
        let servers = db.fetch_servers(&server_ids).await?;
        self.cache.servers = servers.iter().cloned().map(|x| (x.id.clone(), x)).collect();

        // Collect channel ids from servers.
        let mut channel_ids = vec![];
        for server in &servers {
            channel_ids.append(&mut server.channels.clone());
        }

        // Fetch DMs and server channels.
        let mut channels = db.find_direct_messages(&user.id).await?;
        channels.append(&mut db.fetch_channels(&channel_ids).await?);

        // Filter server channels by permission.
        let channels = self.cache.filter_accessible_channels(db, channels).await;

        // Append known user IDs from DMs.
        for channel in &channels {
            match channel {
                Channel::DirectMessage { recipients, .. } | Channel::Group { recipients, .. } => {
                    user_ids.extend(&mut recipients.clone().into_iter());
                }
                _ => {}
            }
        }

        let voice_states = if fields.voice_states {
            let mut voice_state_server_members: HashMap<String, HashSet<String>> = HashMap::new();

            // fetch voice states for all the channels we can see
            let mut voice_states = Vec::new();

            for channel in channels.iter().filter(|c| {
                matches!(
                    c,
                    Channel::DirectMessage { .. }
                        | Channel::Group { .. }
                        | Channel::TextChannel { voice: Some(_), .. }
                )
            }) {
                if let Ok(Some(voice_state)) =
                    get_channel_voice_state(&UserVoiceChannel::from_channel(channel)).await
                {
                    if let Some(server) = channel.server() {
                        let set = voice_state_server_members
                            .entry(server.to_string())
                            .or_default();

                        for participant in &voice_state.participants {
                            user_ids.insert(participant.id.clone());
                            set.insert(participant.id.clone());
                        }
                    } else {
                        for participant in &voice_state.participants {
                            user_ids.insert(participant.id.clone());
                        }
                    }

                    voice_states.push(voice_state);
                }
            }

            // Fetch all the members for for the participants who are in a server
            for (server, user_ids) in voice_state_server_members {
                let user_ids = user_ids.into_iter().collect::<Vec<_>>();
                let voice_members = db.fetch_members(&server, &user_ids).await?;

                members.extend(voice_members);
            }

            Some(voice_states)
        } else {
            None
        };

        // Fetch user data; self is already in the cache.
        user_ids.remove(&user.id);
        let user_ids: Vec<_> = user_ids.into_iter().collect();
        let users = db.fetch_users(&user_ids).await?;

        self.cache.members = members
            .iter()
            .cloned()
            .map(|x| (x.id.server.clone(), x))
            .collect();

        // Fetch customisations.
        let emojis = if fields.emojis {
            Some(
                db.fetch_emoji_by_parent_ids(
                    &servers
                        .iter()
                        .map(|x| x.id.to_string())
                        .collect::<Vec<String>>(),
                )
                .await?
                .into_iter()
                .map(|emoji| emoji.into())
                .collect(),
            )
        } else {
            None
        };

        // Fetch user settings
        let user_settings = if !fields.user_settings.is_empty() {
            Some(
                db.fetch_user_settings(&user.id, &fields.user_settings)
                    .await?,
            )
        } else {
            None
        };

        // Fetch channel unreads
        let channel_unreads = if fields.channel_unreads {
            Some(
                db.fetch_unreads(&user.id)
                    .await?
                    .into_iter()
                    .map(|unread| unread.into())
                    .collect(),
            )
        } else {
            None
        };

        // Copy data into local state cache.
        self.cache.users = users.iter().cloned().map(|x| (x.id.clone(), x)).collect();
        self.cache
            .users
            .insert(self.cache.user_id.clone(), user.clone());
        self.cache.channels = channels
            .iter()
            .cloned()
            .map(|x| (x.id().to_string(), x))
            .collect();

        let known_ids: Vec<_> = self.cache.users.keys().cloned().collect();
        let users = if fields.users {
            let presences = get_presences(&known_ids).await;
            let mut users = join_all(users.into_iter().map(|other_user| {
                let presence = presences
                    .get(other_user.id.as_str())
                    .copied()
                    .unwrap_or_default();
                let perspective = &user;
                async move {
                    let mut other = other_user
                        .into_known(perspective, presence.is_online())
                        .await;
                    other.mobile_online = other.online && presence.is_mobile();
                    other.auto_away = other.online.then_some(presence.is_auto_away());
                    other
                }
            }))
            .await;

            let presence = presences.get(user.id.as_str()).copied().unwrap_or_default();
            let mut own_user = user.into_self(true).await;
            own_user.mobile_online = own_user.online && presence.is_mobile();
            own_user.auto_away =
                (own_user.online && presence.is_online()).then_some(presence.is_auto_away());
            users.push(own_user);
            Some(users)
        } else {
            None
        };

        // Set subscription state internally.
        self.reset_state().await;
        self.insert_subscription(self.private_topic.clone()).await;

        for id in known_ids {
            self.insert_subscription(id).await;
        }

        for server in &servers {
            self.insert_subscription(server.id.clone()).await;

            if self.cache.is_bot {
                self.insert_subscription(format!("{}u", server.id)).await;
            }
        }

        for channel in &channels {
            self.insert_subscription(channel.id().to_string()).await;
        }

        Ok(EventV1::Ready {
            users,
            servers: if fields.servers {
                Some(join_all(servers.into_iter().map(|server| server.into(db))).await)
            } else {
                None
            },
            channels: if fields.channels {
                Some(channels.into_iter().map(Into::into).collect())
            } else {
                None
            },
            members: if fields.members {
                Some(members.into_iter().map(Into::into).collect())
            } else {
                None
            },
            voice_states,

            emojis,
            user_settings,
            channel_unreads,

            policy_changes,
        })
    }

    /// Re-determine the currently accessible server channels
    pub async fn recalculate_server(&mut self, db: &Database, id: &str, event: &mut EventV1) {
        if let Some(server) = self.cache.servers.get(id) {
            let mut channel_ids = HashSet::new();
            let mut added_channels = vec![];
            let mut removed_channels = vec![];

            let id = &id.to_string();
            for (channel_id, channel) in &self.cache.channels {
                if channel.server() == Some(id) {
                    channel_ids.insert(channel_id.clone());

                    if self.cache.can_view_channel(db, channel).await {
                        added_channels.push(channel_id.clone());
                    } else {
                        removed_channels.push(channel_id.clone());
                    }
                }
            }

            let known_ids = server.channels.iter().cloned().collect::<HashSet<String>>();

            let mut bulk_events = vec![];

            for id in added_channels {
                self.insert_subscription(id).await;
            }

            for id in removed_channels {
                self.remove_subscription(&id).await;
                self.cache.channels.remove(&id);

                bulk_events.push(EventV1::ChannelDelete { id });
            }

            // * NOTE: currently all channels should be cached
            // * provided that a server was loaded from payload
            let unknowns = known_ids
                .difference(&channel_ids)
                .cloned()
                .collect::<Vec<String>>();

            if !unknowns.is_empty() {
                if let Ok(channels) = db.fetch_channels(&unknowns).await {
                    let viewable_channels =
                        self.cache.filter_accessible_channels(db, channels).await;

                    for channel in viewable_channels {
                        self.cache
                            .channels
                            .insert(channel.id().to_string(), channel.clone());

                        self.insert_subscription(channel.id().to_string()).await;
                        bulk_events.push(EventV1::ChannelCreate(channel.into()));
                    }
                }
            }

            if !bulk_events.is_empty() {
                let mut new_event = EventV1::Bulk { v: bulk_events };
                std::mem::swap(&mut new_event, event);

                if let EventV1::Bulk { v } = event {
                    v.push(new_event);
                }
            }
        }
    }

    /// Handle an incoming event for protocol version 1
    pub async fn handle_incoming_event_v1(&mut self, db: &Database, event: &mut EventV1) -> bool {
        /* Superseded by private topics.
          if match event {
            EventV1::UserRelationship { id, .. }
            | EventV1::UserSettingsUpdate { id, .. }
            | EventV1::ChannelAck { id, .. } => id != &self.cache.user_id,
            EventV1::ServerCreate { server, .. } => server.owner != self.cache.user_id,
            EventV1::ChannelCreate(channel) => match channel {
                Channel::SavedMessages { user, .. } => user != &self.cache.user_id,
                Channel::DirectMessage { recipients, .. } | Channel::Group { recipients, .. } => {
                    !recipients.contains(&self.cache.user_id)
                }
                _ => false,
            },
            _ => false,
        } {
            return false;
        }*/

        // An event may trigger recalculation of an entire server's permission.
        // Keep track of whether we need to do anything.
        let mut queue_server = None;

        // It may also need to sub or unsub a single value.
        let mut queue_add = None;
        let mut queue_remove = None;

        match event {
            EventV1::ChannelCreate(channel) => {
                let id = channel.id().to_string();
                if self
                    .cache
                    .can_view_channel(db, &channel.clone().into())
                    .await
                {
                    self.insert_subscription(id.clone()).await;
                    self.cache.channels.insert(id, channel.clone().into());
                } else {
                    return false;
                }
            }
            EventV1::ChannelUpdate {
                id, data, clear, ..
            } => {
                let could_view: bool = if let Some(channel) = self.cache.channels.get(id) {
                    self.cache.can_view_channel(db, channel).await
                } else {
                    false
                };

                if let Some(channel) = self.cache.channels.get_mut(id) {
                    for field in clear {
                        channel.remove_field(&field.clone().into());
                    }

                    channel.apply_options(data.clone().into());
                }

                if !self.cache.channels.contains_key(id) {
                    if let Ok(channel) = db.fetch_channel(id).await {
                        self.cache.channels.insert(id.clone(), channel);
                    }
                }

                if let Some(channel) = self.cache.channels.get(id) {
                    let can_view = self.cache.can_view_channel(db, channel).await;
                    if could_view != can_view {
                        if can_view {
                            queue_add = Some(id.clone());
                            *event = EventV1::ChannelCreate(channel.clone().into());
                        } else {
                            queue_remove = Some(id.clone());
                            *event = EventV1::ChannelDelete { id: id.clone() };
                        }
                    }
                }
            }
            EventV1::ChannelDelete { id } => {
                self.remove_subscription(id).await;
                self.cache.channels.remove(id);
            }
            EventV1::ChannelGroupJoin { user, .. } => {
                self.insert_subscription(user.clone()).await;
            }
            EventV1::ChannelGroupLeave { id, user, .. } => {
                if user == &self.cache.user_id {
                    self.remove_subscription(id).await;
                } else if !self.cache.can_subscribe_to_user(user) {
                    self.remove_subscription(user).await;
                }
            }

            EventV1::ServerCreate {
                id,
                server,
                channels,
                emojis: _,
                voice_states: _,
            } => {
                self.insert_subscription(id.clone()).await;

                if self.cache.is_bot {
                    self.insert_subscription(format!("{}u", id)).await;
                }

                self.cache.servers.insert(id.clone(), server.clone().into());
                let member = Member {
                    id: MemberCompositeKey {
                        server: server.id.clone(),
                        user: self.cache.user_id.clone(),
                    },
                    ..Default::default()
                };
                self.cache.members.insert(id.clone(), member);

                for channel in channels {
                    self.cache
                        .channels
                        .insert(channel.id().to_string(), channel.clone().into());
                }

                queue_server = Some(id.clone());
            }
            EventV1::ServerUpdate {
                id, data, clear, ..
            } => {
                if let Some(server) = self.cache.servers.get_mut(id) {
                    for field in clear {
                        server.remove_field(&field.clone().into());
                    }

                    server.apply_options(data.clone().into());
                }

                if data.default_permissions.is_some() {
                    queue_server = Some(id.clone());
                }
            }
            EventV1::ServerMemberJoin { .. } => {
                // We will always receive ServerCreate when joining a new server.
            }
            EventV1::ServerMemberLeave { id, user, .. } => {
                if user == &self.cache.user_id {
                    self.remove_subscription(id).await;
                    self.remove_active_server(id).await;

                    if let Some(server) = self.cache.servers.remove(id) {
                        for channel in &server.channels {
                            self.remove_subscription(channel).await;
                            self.cache.channels.remove(channel);
                        }
                    }
                    self.cache.members.remove(id);
                }
            }
            EventV1::ServerDelete { id } => {
                self.remove_subscription(id).await;

                if let Some(server) = self.cache.servers.remove(id) {
                    for channel in &server.channels {
                        self.remove_subscription(channel).await;
                        self.cache.channels.remove(channel);
                    }
                }
                self.cache.members.remove(id);
            }
            EventV1::ServerMemberUpdate { id, data, clear } => {
                if id.user == self.cache.user_id {
                    if let Some(member) = self.cache.members.get_mut(&id.server) {
                        for field in &clear.clone() {
                            member.remove_field(&field.clone().into());
                        }

                        member.apply_options(data.clone().into());
                    }

                    if data.roles.is_some() || clear.contains(&v0::FieldsMember::Roles) {
                        queue_server = Some(id.server.clone());
                    }
                }
            }
            EventV1::ServerRoleUpdate {
                id,
                role_id,
                data,
                clear,
                ..
            } => {
                if let Some(server) = self.cache.servers.get_mut(id) {
                    if let Some(role) = server.roles.get_mut(role_id) {
                        for field in &clear.clone() {
                            role.remove_field(&field.clone().into());
                        }

                        role.apply_options(data.clone().into());
                    }
                }

                if data.rank.is_some() || data.permissions.is_some() {
                    if let Some(member) = self.cache.members.get(id) {
                        if member.roles.contains(role_id) {
                            queue_server = Some(id.clone());
                        }
                    }
                }
            }
            EventV1::ServerRoleDelete { id, role_id } => {
                if let Some(server) = self.cache.servers.get_mut(id) {
                    server.roles.remove(role_id);
                }

                if let Some(member) = self.cache.members.get(id) {
                    if member.roles.contains(role_id) {
                        queue_server = Some(id.clone());
                    }
                }
            }

            EventV1::UserUpdate {
                id, data, event_id, ..
            } => {
                if let Some(id) = event_id {
                    if self.cache.seen_events.contains(id) {
                        return false;
                    }

                    self.cache.seen_events.put(id.to_string(), ());
                }

                *event_id = None;
                // Older publishers may omit derived presence fields. Clear them
                // explicitly when presence becomes hidden or goes offline.
                if data.online == Some(false)
                    || data
                        .status
                        .as_ref()
                        .and_then(|status| status.presence.as_ref())
                        == Some(&v0::Presence::Invisible)
                    || ((data.mobile_online == Some(true) || data.auto_away == Some(true))
                        && self
                            .cache
                            .users
                            .get(&self.cache.user_id)
                            .is_some_and(|viewer| {
                                viewer.relationship_with(id) == RelationshipStatus::BlockedOther
                            }))
                {
                    data.mobile_online = Some(false);
                    data.auto_away = Some(false);
                }
            }
            EventV1::UserRelationship { id, user, .. } => {
                // `id` is the recipient and `user.id` is the other user. Keep
                // the viewer's relationship current for presence visibility.
                if id == &self.cache.user_id {
                    if let Some(viewer) = self.cache.users.get_mut(id) {
                        let relations = viewer.relations.get_or_insert_with(Vec::new);
                        relations.retain(|relation| relation.id != user.id);
                        if user.relationship != v0::RelationshipStatus::None {
                            relations.push(Relationship {
                                id: user.id.clone(),
                                status: user.relationship.clone().into(),
                            });
                        }
                    }
                }
                self.cache
                    .users
                    .insert(user.id.clone(), user.clone().into());

                if self.cache.can_subscribe_to_user(&user.id) {
                    self.insert_subscription(user.id.clone()).await;
                } else {
                    self.remove_subscription(&user.id).await;
                }
            }

            EventV1::Message(message) => {
                // Since Message events are fanned out to many clients,
                // we must reconstruct the relationship value at this end.
                if let Some(user) = &mut message.user {
                    user.relationship = self
                        .cache
                        .users
                        .get(&self.cache.user_id)
                        .expect("missing self?")
                        .relationship_with(&message.author)
                        .into();
                }
            }

            _ => {}
        }

        // Calculate server permissions if requested.
        if let Some(server_id) = queue_server {
            self.recalculate_server(db, &server_id, event).await;
        }

        // Sub / unsub accordingly.
        if let Some(id) = queue_add {
            self.insert_subscription(id).await;
        }

        if let Some(id) = queue_remove {
            self.remove_subscription(&id).await;
        }

        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_tungstenite::{client_async, tungstenite::Message};
    use futures::{SinkExt, StreamExt};
    use revolt_database::{
        Presence, Session, User, UserStatus,
        events::{client::Ping, server::ClientMessage},
        iso8601_timestamp::Timestamp,
    };
    use revolt_presence::{
        MOBILE_FLAG, create_session, delete_session, get_presence, set_session_idle,
    };
    use std::{num::NonZeroUsize, sync::LazyLock};
    use tokio::{
        net::{TcpListener, TcpStream},
        time::{Duration, timeout},
    };
    use tokio_util::compat::TokioAsyncReadCompatExt;

    #[tokio::test]
    async fn live_presence_is_hidden_after_a_block() {
        let db = Database::Reference(Default::default());
        let viewer = User {
            id: "viewer".to_string(),
            ..Default::default()
        };
        let blocked = User {
            id: "other".to_string(),
            ..Default::default()
        };
        let mut state = State::from(
            viewer.clone(),
            "auth-session".to_string(),
            NonZeroUsize::MIN,
        );
        let mut user = blocked.into_known_static(false).await;
        user.relationship = v0::RelationshipStatus::BlockedOther;
        let mut relationship = EventV1::UserRelationship {
            id: viewer.id.clone(),
            user,
        };
        assert!(state.handle_incoming_event_v1(&db, &mut relationship).await);
        assert_eq!(state.clone_user().id, viewer.id);

        for mobile_online in [Some(true), Some(false)] {
            let mut update = EventV1::UserUpdate {
                id: "other".to_string(),
                data: v0::PartialUser {
                    online: Some(true),
                    mobile_online,
                    auto_away: Some(true),
                    ..Default::default()
                },
                clear: vec![],
                event_id: None,
            };
            assert!(state.handle_incoming_event_v1(&db, &mut update).await);
            let EventV1::UserUpdate { data, .. } = update else {
                unreachable!()
            };
            assert_eq!(data.mobile_online, Some(false));
            assert_eq!(data.auto_away, Some(false));
        }
    }

    #[tokio::test]
    async fn live_offline_and_invisible_updates_clear_auto_away_even_for_older_publishers() {
        let db = Database::Reference(Default::default());
        let mut state = State::from(User::default(), "auth-session".into(), NonZeroUsize::MIN);
        for data in [
            v0::PartialUser {
                online: Some(false),
                ..Default::default()
            },
            v0::PartialUser {
                status: Some(v0::UserStatus {
                    presence: Some(v0::Presence::Invisible),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ] {
            let mut event = EventV1::UserUpdate {
                id: "other".into(),
                data,
                clear: vec![],
                event_id: None,
            };
            assert!(state.handle_incoming_event_v1(&db, &mut event).await);
            assert_eq!(
                serde_json::to_value(event).unwrap()["data"]["auto_away"],
                false
            );
        }
    }

    #[tokio::test]
    async fn socket_ready_idle_broadcast_and_disconnect_respect_presence_visibility() {
        static DB: LazyLock<Database> = LazyLock::new(|| Database::Reference(Default::default()));
        let db = &*DB;
        revolt_config::config().await;
        let mut viewer = User {
            id: ulid::Ulid::new().to_string(),
            ..Default::default()
        };
        let mut targets = Vec::new();
        for (relationship, invisible, flags, idle) in [
            (RelationshipStatus::Friend, false, Some(MOBILE_FLAG), true),
            (RelationshipStatus::Friend, false, Some(0), false),
            (RelationshipStatus::Friend, false, None, false),
            (RelationshipStatus::Friend, true, Some(MOBILE_FLAG), true),
            (
                RelationshipStatus::BlockedOther,
                false,
                Some(MOBILE_FLAG),
                true,
            ),
        ] {
            let target = User {
                id: ulid::Ulid::new().to_string(),
                status: Some(UserStatus {
                    presence: Some(if invisible {
                        Presence::Invisible
                    } else {
                        Presence::Busy
                    }),
                    text: Some("my status".into()),
                }),
                ..Default::default()
            };
            db.insert_user(&target).await.unwrap();
            let visible =
                flags.is_some() && !invisible && relationship != RelationshipStatus::BlockedOther;
            let expected = (
                visible,
                visible && flags == Some(MOBILE_FLAG),
                visible && idle,
            );
            viewer
                .relations
                .get_or_insert_with(Vec::new)
                .push(Relationship {
                    id: target.id.clone(),
                    status: relationship,
                });
            let session = match flags {
                Some(flags) => {
                    let session = create_session(&target.id, flags).await.unwrap().0;
                    if idle {
                        assert!(set_session_idle(&target.id, session, true).await);
                    }
                    Some(session)
                }
                None => None,
            };
            targets.push((target, expected, session));
        }

        let idle_viewer_session = create_session(&viewer.id, MOBILE_FLAG).await.unwrap().0;
        assert!(set_session_idle(&viewer.id, idle_viewer_session, true).await);
        db.insert_user(&viewer).await.unwrap();
        let auth_session = Session {
            id: ulid::Ulid::new().to_string(),
            user_id: viewer.id.clone(),
            token: "test-token".into(),
            name: "test session".into(),
            last_seen: Timestamp::now_utc(),
            origin: None,
            subscription: None,
        };
        auth_session.save(db).await.unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, addr) = listener.accept().await.unwrap();
            crate::websocket::client(db, stream, addr).await;
        });
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut socket, _) = client_async(
            format!("ws://{addr}/?format=msgpack&client=mobile&ready=users"),
            stream.compat(),
        )
        .await
        .unwrap();
        let encode =
            |message: ClientMessage| Message::Binary(rmp_serde::to_vec_named(&message).unwrap());
        let decode =
            |message: Message| -> EventV1 { rmp_serde::from_slice(&message.into_data()).unwrap() };
        let limit = Duration::from_secs(5);
        socket
            .send(encode(ClientMessage::SetIdle { idle: true }))
            .await
            .unwrap();
        socket
            .send(encode(ClientMessage::Authenticate {
                token: auth_session.token,
            }))
            .await
            .unwrap();
        let message = timeout(limit, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(decode(message), EventV1::Authenticated));
        let event = decode(
            timeout(limit, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
        );
        let encoded = serde_json::to_value(&event).unwrap();
        let wire_users = encoded["users"].as_array().unwrap();
        let EventV1::Ready {
            users: Some(users), ..
        } = event
        else {
            panic!("expected Ready users");
        };
        let own_user = users.iter().find(|user| user.id == viewer.id).unwrap();
        assert!(own_user.online && own_user.mobile_online);
        assert_eq!(own_user.auto_away, Some(false));
        for (target, (online, mobile, away), _) in &targets {
            let user = users.iter().find(|user| user.id == target.id).unwrap();
            assert_eq!(
                (user.online, user.mobile_online, user.auto_away),
                (*online, *mobile, online.then_some(*away))
            );
            if *away {
                let status = user.status.as_ref().unwrap();
                assert_eq!(status.presence, Some(v0::Presence::Busy));
                assert_eq!(status.text.as_deref(), Some("my status"));
            }
            let wire_user = wire_users
                .iter()
                .find(|user| user["_id"] == target.id)
                .unwrap();
            assert_eq!(
                wire_user
                    .get("mobile_online")
                    .and_then(|value| value.as_bool()),
                mobile.then_some(true)
            );
            assert_eq!(
                wire_user.get("auto_away").and_then(|value| value.as_bool()),
                online.then_some(*away)
            );
            // Old full user payloads don't include the fields.
            let mut legacy = wire_user.clone();
            legacy.as_object_mut().unwrap().remove("mobile_online");
            legacy.as_object_mut().unwrap().remove("auto_away");
            let legacy = serde_json::from_value::<v0::User>(legacy).unwrap();
            assert!(!legacy.mobile_online && legacy.auto_away.is_none());
        }

        for idle in [true, false] {
            socket
                .send(encode(ClientMessage::SetIdle { idle }))
                .await
                .unwrap();
            let message = timeout(limit, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let EventV1::UserUpdate { id, data, .. } = decode(message) else {
                panic!("expected UserUpdate after SetIdle");
            };
            assert_eq!(id, viewer.id);
            assert_eq!(data.online, Some(true));
            assert_eq!(data.mobile_online, Some(true));
            assert_eq!(data.auto_away, Some(idle));
            assert!(data.status.is_none());
        }

        // Repeating the current state leaves the event stream untouched.
        socket
            .send(encode(ClientMessage::SetIdle { idle: false }))
            .await
            .unwrap();
        socket
            .send(encode(ClientMessage::Ping {
                data: Ping::Number(42),
                responded: None,
            }))
            .await
            .unwrap();
        let message = timeout(limit, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            decode(message),
            EventV1::Pong {
                data: Ping::Number(42)
            }
        ));

        let mobile_friend = targets[0].0.clone().into(db, &viewer).await;
        let rest_self = viewer.clone().into_self(false).await;
        for rest_user in [mobile_friend, rest_self] {
            assert!(rest_user.online);
            let wire_user = serde_json::to_value(rest_user).unwrap();
            assert!(wire_user.get("mobile_online").is_none());
            assert!(wire_user.get("auto_away").is_none());
        }

        socket.close(None).await.unwrap();
        drop(socket);
        timeout(limit, server).await.unwrap().unwrap();
        assert!(get_presence(&viewer.id).await.unwrap().is_auto_away());
        assert!(delete_session(&viewer.id, idle_viewer_session).await);
        assert!(!get_presence(&viewer.id).await.unwrap().is_online());
        for (target, _, session) in targets {
            if let Some(session) = session {
                delete_session(&target.id, session).await;
            }
        }
    }
}
