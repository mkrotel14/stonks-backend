# Maintaining and deploying the Stonks backend fork

This repository tracks official Stoat and adds a small set of native voice fixes
required by the Stonks desktop client. Stonks backend `v4.0.3` merges stable Stoat
`v0.16.6` (`f54341ae4d5b9b4414543a2cbdd55f26b4a26ffe`) and retains MongoDB
migration revision 55. Pin deployments by the Stonks image tag and OCI
revision/digest, not by the Stoat version alone.

The original `v4.0.3` revision (`63490c4a`) persisted `voice.mode = "arma3_rr"`
without enabling playable RR voice. With `v4.0.4`, existing records
still load as ordinary voice channels, with their voice settings and normal
permissions intact. The obsolete field is ignored on input and omitted from API
responses and new voice settings. No data migration is required.

## Why this fork exists

Stonks owns calls and media in native Rust. LiveKit supplies room/signalling/SFU
behavior and native WebRTC transports microphone, camera, screen-share, music,
and data packets. The fork preserves these server-side contracts:

- Join tokens permit LiveKit data packets used to synchronize the native music
  player and playlist between call participants.
- Forced channel moves emit an immediate leave event for the old channel.
- `room_finished` removes stale Redis presence and emits leave events even when
  LiveKit omitted one or more participant-left webhooks.
- Duplicate first-participant webhooks create only one call-start system message
  and one ringing transition.
- Failed call-start publication and abrupt room completion release the atomic
  reservation, allowing a later call in the same channel to start normally.
- Voice ingress logs accepted webhook metadata without exposing signed payloads.
- Gifbox handles upstream HTTP/JSON failures without panicking.

Do not drop these changes during an upstream merge. The highest-risk overlap is
`crates/daemons/voice-ingress/src/api.rs`.

## Changes inherited from earlier Stoat upgrades

The merged upstream includes Stoat 0.15.4 and 0.15.5 plus later changes:

- repairs malformed quoted `last_message_id` values;
- supports MP4 audio MIME types;
- adds invite expiry and maximum-use limits;
- adds managed bot roles and requested bot permissions;
- adds permission control for external emojis;
- fixes webhook and member-role permission updates;
- omits empty MongoDB update operators;
- dual-writes events to Redis and RabbitMQ;
- updates Lapin;
- changes the development Compose S3 image from MinIO to Silo.

The API startup migrates MongoDB through revision 55. Revision 53 repairs quoted
channel IDs and revision 54 enables the external-emoji permission bit for existing
servers. There are no down migrations.

## Configuration

The embedded defaults now include:

```toml
[rabbit.queues]
acks = "internal.ack"
events = "internal.event"

[features.limits.global]
max_invite_duration_days = 30
```

Override files normally inherit omitted defaults, but production configuration
should declare these explicitly. `rabbit.queues.events` is currently a routing
key. The backend publishes ETF-encoded events to the `revolt.default` topic
exchange and does not create a durable consumer queue for you.

Redis remains the gateway delivery path. RabbitMQ is an additional write during
the migration; consumers connected to both transports must deduplicate logical
events.

## Build and image provenance

`.github/workflows/custom-api.yml` publishes `linux/amd64` images under
`ghcr.io/<owner>/stonks-<name>:v4.0.3`: `base`, `api`, `events` (Bonfire),
`voice-ingress`, `crond`, `pushd`, `autumn`, `january`, and `gifbox`.

All eight runtime Dockerfiles accept `BASE_IMAGE`. The Stonks workflow passes
it by digest so every runtime copies binaries from the same base, built from the
release commit. Every image carries the OCI source, version, and revision labels;
runtime images also record the builder digest in `io.stonks.builder.digest`.

Bump `IMAGE_TAG` in the workflow for a new release. A push that updates the
workflow on `main` starts publication. To resume a partial release, rerun the
original run so the source revision stays the same. The workflow does not move
already-published tags.

Before deploying, record the eight runtime digest references from the GitHub
Actions run summary, or look up each tag with `docker buildx imagetools inspect`
after logging in to GHCR. Confirm the full set was published successfully. The
reported Stoat package version cannot prove which Stonks revision was built.

## Pre-deployment checklist

1. Schedule a maintenance window.
2. Back up MongoDB, including the migrations collection.
3. Snapshot Redis if voice/session recovery matters to the rollback window.
4. Back up RabbitMQ definitions when custom exchanges, queues, or bindings exist.
5. Snapshot object storage and record the currently deployed image digests.
6. Build all patched images from one commit and record their OCI revisions.
7. Run:

   ```sh
   cargo fmt --all -- --check
   cargo check -p revolt-database -p revolt-delta -p revolt-voice-ingress -p revolt-gifbox
   ```

8. Exercise the fork-specific voice scenarios in staging.

## Object storage warning

Current `compose.yml` replaces the development MinIO image with Silo while
retaining the `minio` service name, endpoint, credentials, ports, bucket, and
`./.data/minio:/data` volume. This does not prove in-place production storage
compatibility.

Do not start Silo against the only production data copy. Instead:

1. Stop file writes and snapshot the volume.
2. Pin tested Silo and client image digests; avoid moving untagged images.
3. Start Silo against a copy of the data.
4. Verify bucket listing and checksums for existing objects.
5. Verify new upload, download, range request, preview/thumbnail, and delete.
6. Switch production only after those checks pass.
7. Never run MinIO and Silo concurrently against the same filesystem.

Keeping the existing production MinIO service while upgrading the application is
a valid risk-reduction step because the application-facing S3 endpoint is
unchanged.

## Rollout

1. Start MongoDB, Redis, RabbitMQ, and the selected S3-compatible storage.
2. Ensure `revolt.default` exists as a durable topic exchange. Starting `crond`
   first is one way to declare the existing acknowledgement topology.
3. Stop or scale down old API writers.
4. Start exactly one new API instance and wait for migration revision 55.
5. Confirm the API root responds and includes both `stoat` and compatibility
   `revolt` version fields.
6. Start updated `crond`, Bonfire/events, and voice ingress.
7. Start remaining API replicas and services.
8. Monitor MongoDB migrations, Redis publication, RabbitMQ channel errors,
   LiveKit webhook acceptance, and object-storage requests.

## Acceptance checks

### Core and files

- Login, logout, session revocation, Ready payload, and message mutations work.
- Old and new attachments download correctly.
- MP4 audio uploads and plays.
- Existing object checksums match pre-upgrade values.
- Previews, range requests, and deletion work.

### Events and invitations

- Redis-backed WebSocket events still arrive.
- RabbitMQ receives ETF event bodies on `revolt.default` / `internal.event`.
- Existing unlimited invites continue working.
- One-use and expiring invites stop working at the expected boundary.
- `crond` eventually removes expired/exhausted invitations.
- Existing clients can still create invites; the endpoint now accepts optional
  `max_uses` and `expires` fields.

### Voice, music, and cues

- A normal join produces one join event/cue and normal leave produces one leave.
- A forced A-to-B move removes A immediately and does not emit a second cue when
  a delayed A webhook arrives.
- Duplicate first-join webhooks create one call-start message and ringing event.
- `room_finished` without participant-left callbacks clears all stale users,
  emits leaves, finishes the call-start message, and allows a second call in the
  same channel.
- Two controlled clients exchange reliable/lossy LiveKit data packets and keep
  playlist state synchronized through reconnect.
- Music publication, stop, queue changes, permissions, and teardown work.
- Linux and Windows native clients can join, reconnect, switch devices, and leave
  without stale participants.

## Known lifecycle boundary

Redis cleanup currently guards a user who moved to a different channel, but room
state is keyed primarily by channel rather than LiveKit room SID. A very delayed
`room_finished` from an older generation of the same channel could still race a
new room. A future hardening change should store and compare the LiveKit room SID
before deleting channel-wide state. Until then, include rapid same-channel
leave/rejoin in staging tests and inspect voice-ingress logs.

## Rollback

Switching binaries back does not undo MongoDB migrations, invite counters,
expired-invite deletion, managed roles, or object-storage writes. A complete
rollback is:

1. Stop all new-version services.
2. Restore the MongoDB backup.
3. Restore the pre-change object-storage snapshot if storage changed.
4. Restore configuration and RabbitMQ definitions.
5. Start the previous pinned image digests.
6. Verify API, gateway events, files, and voice before reopening traffic.

The local Git branch `backup/pre-stoat-main-2026-09-22` records the fork tip from
before this upstream integration; production recovery should rely on immutable
images and data backups rather than that branch alone.
