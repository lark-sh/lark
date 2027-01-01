# Changelog

Notable changes to Lark are documented here. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows [Semantic Versioning](https://semver.org/).

> **Pre-1.0:** Lark is versioned `0.x`. Breaking changes in `0.x` releases are rare and always called out here; if a release changes the on-disk format, it ships with a migration path. Even so, **back up before upgrading** (see [BACKUP.md](docs/BACKUP.md)) — downgrades aren't supported, so the way back from a bad upgrade is a restore. For how we think about `1.0.0`, see [Project status](README.md#project-status) in the README.

## [0.7.1] — 2027-01-01

### Changed

- The dashboard and the sticky-notes example use `@lark-sh/client` 0.3.

### Fixed

- The dashboard's data editor goes back to the stored value when a write fails. It used to keep showing the value that wasn't saved.

## [0.7.0] — 2027-01-01

### Upgrading

**The server now deletes old WAL files.** The first time each database loads after the upgrade, WAL files that are already in the blob and were last written more than 7 days ago are removed. If something else archives those files, set `LARK_WAL_RETENTION_DAYS=off` before you upgrade.

**Check rules that compare a query's limit or range**, such as `query.limitToFirst <= 100`. Reads that leave the limit out are now denied. To keep allowing them, add `query.limitToFirst === null ||`.

### Security

- A rule that compares `query.limitToFirst`, `query.limitToLast`, `query.startAt`, `query.endAt` or `query.equalTo` with `<`, `<=`, `>` or `>=` now needs the query to have that bound. A missing one counted as 0, so `query.limitToFirst <= 100` allowed a read with no limit.
- Repeating a condition in a transaction no longer copies and hashes the stored value each time, which let a client with read access to a large value hold up its database.

### Added

- `LARK_WAL_RETENTION_DAYS` (default 7): how long to keep a WAL file after its last write, once it has been compacted into the blob. `off` keeps every file. WAL files used to stay on disk for good, so disk use grew with everything ever written to a database. Thank you to @aharbick, who contributed to this in #161.

### Fixed

- `query.equalTo` in rules works with Firebase SDKs, which send it as a start and an end with the same value. Rules like `query.equalTo === auth.uid` denied them.
- Listeners ordered by a child called `key` or `value` no longer get mixed up with ones ordered by key or value on the same path.

## [0.6.0] — 2026-12-31

Many of these fixes came out of a security audit by @aharbick. Thank you!

### Upgrading

**Check rules that use `auth != null` if your app uses Firebase anonymous sign-in.** Anonymous users now count as signed in: `auth` holds their `uid`, and `auth.provider` is `"anonymous"`. Lark used to treat them as signed out. To keep them out, add `&& auth.provider !== 'anonymous'`.

Upgrade both `lark-server` and `lark-edge`.

Some requests that used to succeed are now denied:

- A transaction condition needs read permission for the path it tests.
- An update or transaction is checked against what all its writes leave together, so writes that break a rule only in combination are refused. Writes that are only valid together are now allowed.
- Deleting an object's last child counts as deleting the object, so a rule that needs `newData.exists()` there refuses it.
- An onDisconnect write is checked again when it runs, with the auth the client has then. A client that signs out before it disconnects can have the write refused.

### Security

- Transaction operations named `set`, `update` or `remove`, and updates to a path with a trailing slash, no longer skip `.validate` rules. Unknown transaction operations are refused.
- A transaction condition can no longer be used to test a value the client isn't allowed to read.
- A negative query limit is refused. It passed rules that cap the limit and returned everything.
- A read whose query the server would only partly apply is refused: a shallow read with a query, both `limitToFirst` and `limitToLast`, two starts or two ends (such as `startAt` and `startAfter`), or `equalTo` with a range. A client could use the part that was ignored to satisfy a rule like `query.equalTo === auth.uid` and read the rest of the data. The SDKs never send these.
- A client can no longer be joined to the session, and the auth, of an earlier client that disconnected while the edge was still connecting it or while the backend was overloaded.
- Signing out or changing user on an open connection always takes effect. Firebase SDK sign-outs were ignored, as were auth changes sent while the connection was being set up. If the server can't be told about the change, the client is disconnected.
- A key containing `"` or `\` can no longer break or alter the events other clients receive.
- One client can no longer hold up others on the same backend connection by not reading, or make the edge buffer without limit before it has picked a database. The new limit is `CLIENT_PREROUTING_MAX_BYTES` (default 64 MB).
- The edge limits how often it fetches Google's signing keys, however many tokens with unknown keys it is sent.

### Added

- `auth.token` in rules has every claim of a Firebase ID token, including `email_verified`, `phone_number` and `firebase.sign_in_provider`.
- Rules are checked when a project is saved, and rules the server couldn't load are refused with a message that says what's wrong and where. If a project already has rules like that, its other settings can't be saved from the dashboard until they are fixed.

### Changed

- Changing your dashboard password signs you out everywhere else, and resetting someone's password ends their sessions. An account with a temporary password can only set a new one or log out, and the admin API answers anything else with a 403.
- When a server or a database is too busy to take a client's message, the client is disconnected so it reconnects and sends the message again, and REST requests get an error. Messages used to be lost without a sign.
- With `LARK_WAL_SYNC_INTERVAL_MS=0`, a write that couldn't be saved is answered with `unavailable`. It used to be acked.
- REST requests with an invalid token are refused before the body is read.
- Checking a large update against the rules takes time in proportion to its size. An update with 50,000 keys took a minute and now takes a fraction of a second.
- Updated ws, js-yaml and minimatch in the dashboard, and ws in the sticky-notes example. None of them ships in the edge image.

### Fixed

- An increment of a value that isn't in memory, as after a restart, adds to the stored value. It counted from 0, so incrementing a stored 41 left 1.
- `onDisconnect().remove()` and `onDisconnect().set(null)` from Firebase SDKs remove the data. They were acked and then did nothing.
- Timestamps and increments in onDisconnect writes are worked out when the client disconnects.
- A disk that fills up no longer leaves a damaged line in the WAL, which stopped the database from loading, and writes that didn't fit are no longer reported as saved.
- When the connection between an edge and a server fails, the clients on it are disconnected from their databases, so their onDisconnect writes run.
- In rules, `isString()` is no longer true for an object that a write lands inside, `hasChildren()` is true for stored objects, and server values in a transaction are seen as the numbers they become.
- The edge finds `.volatile` paths in rules with trailing commas or unquoted keys.
- WebSocket connections refused for a missing project no longer use up client IDs until the edge restarts.
- Long-poll clients that the edge drops are told so, and reconnect.
- Recovering from a failed WAL write no longer adds a `/__wal_recovery_test` key to the database.

## [0.5.3] — 2026-12-31

### Security

- Firebase custom tokens are only accepted from a service account in the project's own Firebase project. The issuer check matched only the end of the name, so a crafted token signed by another project's service account could sign in as any user. Projects without a Firebase project ID weren't affected. Upgrade `lark-edge`.

## [0.5.2] — 2026-12-29

### Fixed

- A write that a Lark SDK client retries after reconnecting is no longer applied twice. If the connection dropped after the server applied a write but before its ack arrived, an increment counted twice, and a `transaction()` ran again on its own result. The edge now gives a reconnecting client its previous connection ID back and passes it to the server, which already had the check. Existing SDK versions send what's needed. Both `lark-edge` and `lark-server` need this release. Firebase SDK clients retry writes with nothing that identifies them, so their increments can still count twice.
- Write deduplication and tainted write detection work past a connection's first 500 writes. From then on, each new write replaced the one before it in the list of recent writes, so the latest ones were forgotten first.

### Changed

- Connection IDs are random. They were a timestamp and a counter, so they could be guessed, and two edges could give out the same one. That didn't matter while the server ignored them.

## [0.5.1] — 2026-12-16

### Changed

- While a request's rules load data from the blob, other databases on the same core get their turn between loads.
- `make up-release` pulls the published images before starting them, so a `latest` image cached from an earlier release no longer keeps running after a new one is published. If the pull fails, as when offline, it starts the images already on the machine.

### Added

- `LARK_MAX_RULES_LOADS` (default 1,000,000): the most blob paths one request's rules may load. A request that needs more is denied with `permission_denied` and a warning in the server log.

### Fixed

- A write whose rules read the stored value of each child it touches, such as a `$item/.validate` comparing `newData` with `data`, is no longer denied when more than 50 of those children are only in the blob. The rules stopped at the first child waiting on a load, loaded it and started over, and gave up after 50 rounds, so the same write succeeded on retry. They now check every child before loading what they need, so the number of rounds no longer depends on how many children the write has. (thanks @aharbick)

## [0.5.0] — 2026-12-10

### Upgrading

`sidecar.lark` moves to a new format. An older sidecar is ignored on first use, so its free space goes unused until the next full compaction. The blob and WAL formats haven't changed, and an older server ignores a new sidecar the same way.

`lark-blob` callers pass the WAL sequence to `open_with_sidecar` and `apply_updates_with_sidecar`, and should call `finish_interrupted_flush` before reading a blob that may have crashed.

The server ignores the `x` volatile flag on writes. To keep writes to a path out of storage, mark it `.volatile` in your rules.

### Security

- lark-edge now builds with Go 1.27.4, which fixes an HTTP/1 server crash in `http.MaxBytesReader` (GO-2026-6859). The edge wraps request bodies in it on its public HTTP endpoints, so the crash was reachable.
- Updated serde_json to 1.0.157 (RUSTSEC-2026-0650, RUSTSEC-2026-0649, RUSTSEC-2026-0659) and url to 2.5.9 (RUSTSEC-2026-0592). lark-server doesn't enable serde_json's `raw_value` feature or deserialize maps with `bool` keys, and it uses `url` only through `ureq`, for the coordinator URL the operator sets, so none of these were reachable; the update clears the advisories.
- Refreshed the dashboard's and the sticky-notes example's npm lockfiles to pick up fixed versions of ws, cross-spawn, minimatch and typescript-eslint. The dashboard bundle includes only ws's browser stub, and the rest are build tools, so none of them ships in the edge image.

### Changed

- `lark-server` deregisters from the coordinator on a graceful shutdown, so clients are routed away from it right away instead of until its heartbeat times out, which took about a minute. Proxies no longer write a heartbeat for a server they have no open connection to, so a server that stops without deregistering drops out of routing once `HEARTBEAT_TIMEOUT` passes, not after up to twice that.
- A write that leaves the data as it was no longer sends events, and an update sends only the keys that changed. The comparison uses data already in memory and never reads from disk, so listeners may still receive an unchanged write to data that isn't loaded. Clients keep receiving their ack.
- A listener below an update's path no longer receives its whole value again when none of the update's keys reach it.
- A listener below an update's path receives the keys that write below it as a patch, as if the update had been sent at its path. It used to receive its whole value again, and the server read that value back from the blob when it wasn't in memory. A listener still receives its whole value when a key writes at or above its path.
- A write that leaves the data as it was stays out of the WAL: a set of the value already there, an update whose every key held its value, or a remove of something absent. An update with any changed key is written as sent. As with events, only data already in memory counts as unchanged.
- Updates and removes follow the rules' `.volatile` as sets do: on a volatile path they go to listeners in batches without being stored, and elsewhere they are stored like any write. The server ignores the `x` volatile flag a client puts on a write. A flagged update or remove used to change the data in memory without saving it, and Firebase SDK merges to a volatile path were stored.
- A loaded database no longer reserves about 30 MB before it holds any data. Its inbox reserved room for 16,384 messages of about 1.5 KB each, which became resident as messages went through, and the blob read cache sized its LRU table for its full 128,000 regions. Inbox messages are now boxed and the LRU table grows as it fills, with the same limits.
- WAL entries waiting for compaction take less than half the memory they did. A database holds each as the JSON line it wrote, with a path index, and parses an entry only when reading data back from the blob needs it.
- A multi-path update is held for compaction under the paths its keys write to. Reading data back from the blob used to replay every update made at a path above it, so with updates sent at the root, each read parsed every write since the last compaction, about 30 ms with 5 MB waiting. A read now replays only the updates whose keys reach it, and only those keys.
- Subtree eviction, per-database promotion stats and client auth changes log at debug rather than info, since they repeat for every database and client. Auth change lines include the user's uid.
- Compaction batches change existing blob bytes only during their flush, and the sidecar records those writes first, so a crash during a flush is finished on the next load.
- The sidecar is stamped with its WAL sequence and checksummed. A crash mid-batch can no longer lead to live regions being reused.
- A database with a damaged WAL file refuses to load, naming the file and line, and leaves the file as it is. That now includes a line cut short at the end of the newest file, which used to be skipped and then stall compaction. To recover, remove the damaged line.
- The storage worker syncs each finished WAL file before compacting it, so WAL rotation doesn't wait for one, and a clean shutdown always syncs the current WAL file.
- With `LARK_FSYNC_ON_WAL_FLUSH` on, a new WAL file's directory is synced before anything is acknowledged from it. Creating a sidecar or blob always syncs its directory. Directory syncs no longer block other databases on the core.

### Added

- `db_metrics` lines carry `held_wal_bytes` and `held_wal_entries`: the WAL entries a database holds in memory until compaction puts them in the blob.
- Crash-image tests in `server/tests/integration_crash.rs`, covering process kills and power loss. See [TESTING.md](TESTING.md#how-we-test-this).

### Fixed

- A multi-path update's keys may start or end with a slash below the root, as at it: `ref('app').update({'/posts/p1': post})` writes `/app/posts/p1`. Such an update was refused as an invalid path. Two keys that name the same path once trimmed, like `a` and `/a`, are refused.
- A transaction's null condition passes on a path with no data on blob-backed databases. It used to fail on any path that had been read or checked, so a `transaction()` on an empty path retried until it gave up.
- A set to null inside a transaction deletes the value. It used to be skipped, and the transaction was still acknowledged.
- A native client that authenticates again, as when switching users, gets an answer under that request's ID. Before its first read or write it got no answer, and afterwards the answer carried the first auth's ID, so the client timed out either way. A rejected token there now gets an auth error.
- Security rules see an array in a write as the integer-keyed object it is stored as, as Firebase does. `hasChildren()`, `child()` and `$index` rules found no children in an array, so writing `[{"amount": "10"}]` was denied by rules that accept `{"0": {"amount": "10"}}`. (thanks @aharbick)
- A native client's `signOut()` signs the connection out. lark-edge didn't recognize its UNAUTH message, so the client never got an answer and the connection kept the previous user's auth. UNAUTH is now handled as an auth with no token: it is answered under its request ID and the connection becomes anonymous. (thanks @aharbick)
- A set to a path the rules mark `.volatile` gets an ack when it carries a request ID, as every Firebase SDK write does, and a NACK when it is over the volatile size limit. Firebase SDK clients used to wait forever for an answer. Native clients send volatile writes without a request ID and are unaffected.
- A rules change reaches every database that loads afterwards. A server core kept a project's rules after its last database there unloaded, and rule changes are only sent to cores with a database loaded, so a database that loaded there later could run with the old rules until the server restarted. A core now drops a project's rules when it stops using them and fetches the current ones on the next load.
- A Firebase SDK connection whose first operation is over 16 KB, such as a large `set()` before any read, connects normally. The edge looked for the database path in each 16 KB piece on its own, found none, and the connection never got past routing.
- Writes from Firebase SDK clients count their size. It was always 0, so `write_bytes` and `volatile_bytes_in` in `db_metrics` left them out, and the per-database write-rate limiter never charged them.

## [0.4.0] — 2026-10-31

### Upgrading

The on-disk format hasn't changed. REST clients may need updating, because several responses now follow Firebase's documented behavior:

- A rules denial is a 401, not a 403.
- An empty PUT or POST is a 400. An empty PUT used to delete the location, so a client that relied on that has to send `null`.
- Plain reads no longer include `.priority`. Add `format=export` to get priorities.
- SSE patch events have keys relative to `path`, and a patch across parents arrives as several events.
- The ETag of an empty location is `null_etag`, and `if-match` and `X-Firebase-ETag` are a 400 where they don't apply.

If you back up with the `.compacting` marker, add the `flock` step in [BACKUP.md](docs/BACKUP.md).

### Security

- Updated klauspost/compress to 1.18.7 (GHSA-259r-337f-4rfw, an integer overflow in `s2.NewDict`). lark-edge uses only the package's zstd decoder, so it wasn't affected; the update clears the alert.
- Refreshed the dashboard's and the sticky-notes example's npm lockfiles to pick up fixed versions of vite, source-map-js, browserslist, baseline-browser-mapping, js-yaml and brace-expansion. These are build and dev-server tools; none of them ships in the edge image, which embeds only the built dashboard.
- Updated rustls to 0.23.46 (GHSA-h2v8-394m-p7vv, GHSA-c8m5-c952-6cm4, GHSA-w44r-93j7-qv28, GHSA-vp88-798v-h67f). lark-server uses it only for outbound HTTPS through `ureq`, without brotli certificate compression or ECH, and never Debug-formats TLS sessions; at worst, a later connection could fall back to a classical-only X25519 key exchange.
- lark-edge now builds with Go 1.27.3, and its image uses Alpine 3.24. Go 1.25 and Alpine 3.20 no longer receive security fixes. The move fixes standard library issues the edge could reach, including an HTTP/2 server crash (GO-2026-6617), HTTP/2 memory exhaustion (GO-2026-6603), HTTP/1 connection desynchronization (GO-2026-6613) and trust in compromised intermediate certificates (GO-2026-6809).
- Updated the edge's Go modules, including golang.org/x/text to fix an infinite loop (GO-2026-5970) and a panic on crafted input (GO-2026-6629). quic-go and webtransport-go stay at their current versions.
- Updated rustls-webpki to 0.103.16 and webpki-roots to 1.0.11 (RUSTSEC-2026-0382, RUSTSEC-2026-0381) so that lark-server's outbound HTTPS no longer trusts distrusted intermediate certificates.
- Updated zstd to 0.14 (RUSTSEC-2026-0391, RUSTSEC-2026-0398, RUSTSEC-2026-0403). lark-server uses it only for one-shot compression of outbound messages, so the streaming and seekable issues didn't apply; the update clears the advisories.
- Removed jsonwebtoken, which nothing used, and with it rsa (RUSTSEC-2023-0071) and crypto-bigint (RUSTSEC-2026-0387). Neither crate's vulnerable code was reachable.

### Fixed

- `lark-compact` is now safe to run against a live server. It waits for a running batch through a new `.storage.lock` file instead of risking losing that batch or copying a blob as it changes. A batch that followed a compaction could also use offsets from the old blob. Both needed a server running while `lark-compact` ran.
- `lark-compact` syncs the new blob before swapping it in and replaces `blob.lark` atomically, so a crash or power loss can't leave a damaged blob or none at all. It no longer uses `blob.old.lark`.
- A `.compacting` marker left behind now logs a warning after an hour.
- REST ETags now follow the documented table. PUT, POST and DELETE return an ETag when asked, an empty location's ETag is `null_etag`, and it works in `if-match`. PATCH refuses both headers, and GET and POST refuse `if-match`.
- REST reads no longer return `.priority`, and `{".value": v, ".priority": p}` reads as `v`. `format=export` returns priorities.
- SSE patch events now use keys that are children of the event's `path`, instead of full paths at `/`. A patch across several parents arrives as one event per parent.
- A shallow read could list a key whose data was deleted by a write that stored nothing, such as `{"a": null}`.
- An empty REST PUT no longer deletes the location: an empty PUT or POST is a 400. Send `null` to delete.
- A message the server can't parse now gets an error reply instead of being dropped, so a client waiting on it finds out. REST writes that nest too deeply are a 400 rather than a 502.
- REST honors `print=silent` on GET and the `x-http-method-override` query parameter, and refuses a second `orderBy`, and `callback` or `download` on writes.
- A client that connected while its database was being evicted could start a second instance on the same files and then lose every message it sent. It now waits for the old instance to stop.
- Clients of an evicted database no longer hang for up to 10 seconds. The server tells the edge about an unload as it happens instead of at the next heartbeat.
- REST queries with `orderBy="$value"` or `orderBy="$priority"` now use that order. They used to fall back to key order, so `limitToFirst`, `startAt` and the like selected the wrong children.
- A REST shallow read of a sparse array no longer reports `true` for missing indexes.
- Reading a key that didn't exist, when its parent was already in memory, added that key to the parent with a null value. Any later read of the parent returned the null child, a limited query could return it in place of a real row, and a conditional write on the parent could fail because its hash had changed. This also happened to a parent emptied by a delete, once its path was read. A missing key is now simply absent from its parent.
- Deleting every child of a node left an empty collection in the blob, which reads returned as `{}` after compaction. Reads now skip empty collections at any depth.
- Shallow reads could list a key after compaction even though everything under it had been deleted. Compaction now removes a collection from its parent once its last child is deleted, and full compaction removes any left from before this change.
- A multi-path update above a subscribed path could tell that subscriber real data was gone. The view is sent again as a full value, and children not yet loaded into memory went out as null, which happened after a write created a new nested path inside the view or replaced a primitive. Clients saw the data disappear until their next load. These views are now loaded before they're sent.
- Shallow reads could fail with an internal error when a child wasn't loaded into memory. They could also return stale data, because they missed pending updates sent from above the path, and could list a key whose data had just been deleted. Shallow reads now apply pending writes the same way full reads do.
- A write could be denied even though the rules allowed it, when a `.validate` rule applied below a value stored as a primitive. Lark couldn't settle whether paths below the primitive existed, so the rule evaluation ran out of retries and denied the write. Paths below a loaded value now count as absent.
- Writes could be denied when a `.validate` rule applied below a path that had replaced a primitive, or that had been deleted and rewritten. Loading the path never finished, so rule evaluation ran out of retries. Such paths now load fully.

### Changed

- REST requests denied by security rules now get a 401 instead of a 403, as Firebase documents. Clients that check for 403 need updating.
- The `lark-server` image now builds from `Cargo.lock` with the toolchain pinned in `rust-toolchain.toml`. It previously resolved the newest compatible crates and the current stable Rust at build time, so images could contain versions CI had never tested.
- Updated the pinned Rust toolchain to 1.99.1.

## [0.3.0] — 2026-10-11

### Fixed

- A SET or DELETE of the database root (a client setting or removing the whole database, or a REST PUT or DELETE on `/.json`) never reached the blob: compaction skipped root-path WAL entries, so the server's in-memory data changed but the old data came back after a restart or eviction. Updates at the root were not affected. Compaction now applies a root write by deleting every existing top-level key and then applying the batch's writes.
- Deleting a key that had already been deleted, after its value had earlier moved within the blob, wrote a null byte at a stale offset, which could land inside unrelated live data and corrupt it (a string could come back truncated to null, or a container could become unreadable). A delete that finds an already-deleted key now does nothing.
- When one compaction batch wrote below a primitive value (which replaces it with an object) and then deleted everything it had written there, the blob kept the old primitive, so the deleted value came back after a restart or eviction even though clients had seen it removed. Compaction now applies such a batch the way the writes happened in order: the primitive is replaced, and the node is removed if nothing written under it survives.
- A shallow read of a blob-backed collection that had ever had a child deleted could fail, or list the deleted key with whatever bytes sat at a stale offset as its value. Deleted children stay in a collection's index as zero-size null entries, and the shallow reader treated them as live primitive values. This broke shallow `once` queries (which were NACKed) and shallow promotions on such paths. Shallow reads now skip deleted children, matching how path lookups already treat them.
- Fixed a bug where bursts of data were causing issues when echoing back to the client.
- Firebase-protocol responses over 16 KB were split into frames at byte offsets, so a multi-byte character (an em dash, a bullet, any non-ASCII text) landing on a 16,384-byte boundary produced a frame that was not valid UTF-8 on its own. Browsers fail the whole WebSocket on such a frame (close code 1007), and because the client then reconnected and re-requested the same data, any database containing such a character at that position could never finish loading. Frames are now split only at character boundaries. The edge also logs a WARN when a client closes with a protocol-fault code, since that always indicates a server-side bug.
- The server rejected inbound Firebase frames over 16,384 bytes, but the Firebase JS SDK splits at 16,384 UTF-16 code units, so a large write containing non-ASCII text could be refused as malformed. The inbound cap is now three bytes per unit.
- The edge dropped clients whose per-connection outbox exceeded 1000 messages. Firebase-protocol responses are split into 16 KB frames, so a client loading a large database on an ordinary connection could exhaust the count mid-sync, be disconnected, reconnect, re-issue every query, and loop forever without ever finishing. The outbox is now bounded by bytes (`CLIENT_OUTBOX_MAX_BYTES`, default 256 MB) rather than by message count.
- The edge's flat 10-second write deadline could drop a native-protocol client on a slow link while it was still receiving a single large frame. The deadline now scales with payload size (`CLIENT_WRITE_DEADLINE` + payload / `CLIENT_WRITE_MIN_BYTES_PER_SEC`), so it only fires when a client has stopped taking bytes.
- Compaction stored nulls written by updates instead of treating them as deletes, and when a batch deleted a node and then wrote beneath it, the node's old children came back. Nulls written by updates are now deletes, and a deleted node's old children stay deleted.
- `.validate` rules were evaluated at nodes a write leaves null, so nulling a validated path in a multi-path update was denied, and removing a field its parent requires was allowed. Lark now skips `.validate` at any node a write leaves null and checks it everywhere else, the same way for set, update and remove.
- Paths that arrived without a leading slash or with a trailing slash could leak not-yet-loaded data into reads, and the response then failed to encode. Such paths are now handled like their canonical form, and a response that fails to encode logs the request path.
- The edge could crash when a client sent a second AUTH message while the first was still being validated before its connection finished routing: both auth handlers closed the same channel. A second AUTH in that window is now dropped, and the handler already running picks up the newer token. CI now runs the Go tests with the race detector.
- When a connection between the edge and a server died, messages that needed it were dropped silently. The edge now redials until every core has its full set of connections again, closes the clients that were routed through the dead connection so they reconnect, and fails a message that has no live connection right away, with a WARN.

### Added

- Graceful shutdown: on SIGTERM or SIGINT, lark-server stops its databases so each flushes its WAL before the process exits, giving each core up to 8 seconds (under the 10 seconds Docker and Kubernetes allow before SIGKILL). This works when the server runs as PID 1 in a container.
- Server tunables for the remaining per-client and per-request caps that used to be compile-time constants: `LARK_MAX_TRANSACTION_OPS`, `LARK_MAX_ON_DISCONNECT_ACTIONS_PER_CLIENT`, `LARK_MAX_ON_DISCONNECT_BYTES_PER_CLIENT`, and `LARK_MAX_RESPONSE_SIZE` (each also a `--flag`). Defaults are unchanged.

### Changed

- Every place the edge or server drops a client or a message because a defensive limit was hit now logs at WARN with the reason and context: outbox full, write deadline exceeded, backend disconnected, SSE buffer overflow, subscription cap, onDisconnect cap, transaction op cap, response-size rejections, and reliable messages dropped on a full send buffer (throttled to the first and every 1000th). These used to be at debug or trace, or not logged at all.
- The edge logs `Client outbox approaching limit` at WARN when one client's queue crosses `CLIENT_OUTBOX_WARN_BYTES` (default 64 MB), and `Client outbox usage` at INFO once a minute while anything is queued, so the headroom on the cap is visible before anyone hits it.

### Security

- Updated rustls to 0.23.45 (GHSA-2mjx-qc3c-rqvc: TLS 1.3 handshake messages accepted across encryption-level boundaries). lark-server uses it only for outbound HTTPS through `ureq`; inbound TLS is terminated by lark-edge.
- Updated xxhash-rust to 0.8.19 (GHSA-6g2r-675j-hx59, in the xxh3 custom-secret API). Lark uses only xxh64, so it wasn't affected; the update clears the alert.

## [0.2.0] — 2026-08-11

The first public release of Lark, a realtime database server that is also wire-compatible with the Firebase Realtime Database, comprising the `lark-server` database engine (thread-per-core Rust on Glommio/io_uring, per-database write-ahead log, the `lark-blob` on-disk format with lazy loading and incremental compaction, and tunable durability up to fsync-before-ACK), the `lark-edge` gateway in Go (TLS termination, WebSocket/WebTransport/REST transports, JWT auth across four token formats, an embedded admin dashboard), the Firebase security-rules language and query surface, per-database resource limits, and deployment, backup, and observability guides with a one-command Fly.io quickstart.

For what Lark is and how it's tested, start at the [README](README.md) and [TESTING.md](TESTING.md). Subsequent releases will list their changes here in the usual Added/Changed/Fixed form.
