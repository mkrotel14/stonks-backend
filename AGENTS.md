# Stonks backend maintenance rules

These rules apply to this Stoat backend fork. Read the upstream project guidance
as well, but preserve the Stonks-specific behavior below when merging or rebasing
`stoatchat/stoatchat`.

## Fork purpose

This repository remains close to official Stoat while carrying a small native
voice compatibility layer required by the Stonks desktop client. Prefer focused,
reviewable patches over broad divergence. Add an upstream remote and merge
upstream changes; never replace the fork with upstream wholesale.

## Required Stonks behavior

- LiveKit join tokens must permit data packets. Stonks uses reliable/lossy
  LiveKit data channels to synchronize the native music player and playlist; it
  does not use a browser media stack. Preserve `can_publish_data` in
  `crates/core/database/src/voice/voice_client.rs` and permission refreshes in
  `crates/core/database/src/voice/mod.rs`. Any policy change requires a two-client
  playlist synchronization test, including reconnect and permission refresh.
- Voice presence is gateway state, not merely LiveKit room state. Forced channel
  moves and `room_finished` cleanup must emit the corresponding leave events so
  clients remove stale participants and play join/leave cues exactly once.
- LiveKit webhooks are delivered at least once. The first-participant call-start
  transition must remain atomic, suppress duplicate system messages/ringing, and
  release its reservation if message creation fails or a room ends without all
  participant-left callbacks.
- Delayed callbacks must not erase a user's newer voice session. Keep guarded
  Redis cleanup and test moves, reconnects, duplicate callbacks, and room teardown.
- Keep production webhook logs metadata-only. Do not log signed webhook bodies,
  secrets, tokens, message content, or private playlist payloads at info level.
- Preserve recoverable Gifbox/Tenor errors; remote failures must not panic the
  service.

## Upstream integration

- Before an upstream merge, record the old fork tip and create a rollback branch.
- Review overlapping changes semantically, especially
  `crates/daemons/voice-ingress/src/api.rs`, Redis event publishing, LiveKit
  permissions, configuration defaults, migrations, and runtime Dockerfiles.
- Preserve `.github/workflows/custom-api.yml` and the parameterized `BASE_IMAGE`
  arguments in the API and voice-ingress Dockerfiles. Runtime images must copy
  binaries from the matching Stonks base image, not an unrelated upstream
  `latest` image.
- Use commit-specific OCI revision labels and increment the Stonks image tag when
  backend behavior changes. Do not identify a post-release upstream snapshot by
  the Stoat package version alone.
- Treat MongoDB migrations, RabbitMQ routing, and object-storage image changes as
  deployment changes. Require backups and a rollback plan; never test a new S3
  implementation against the only production data copy.

## Verification

Run the narrowest relevant checks first, then at minimum:

```sh
cargo fmt --all -- --check
cargo check -p revolt-database -p revolt-delta -p revolt-voice-ingress -p revolt-gifbox
```

When services are available, verify duplicate join webhooks, normal leave,
forced channel moves, `room_finished` without prior leaves, a second call in the
same channel, LiveKit data packets for playlist synchronization, Redis gateway
events, and RabbitMQ dual writes. Do not claim live-call or deployment validation
from compilation alone.

Follow `docs/docs/developing/backend/stonks-fork.md` for upgrade, image, rollout,
and rollback details.
