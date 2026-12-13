# Protobase Realtime

Multi-tenant WebSocket relay for Protobase apps: server-to-client push, plus filtered, verified user-to-user events.

## How messages flow

### App to people

When something happens, the app sends it to the relay over HTTP. The relay pushes it to every socket of the channel's
members. Use this for anything users should see right away. For example, someone posts in a conversation. The app
saves the post and publishes it to the conversation's channel.

```http
POST /apps/chat/publish
Authorization: Bearer <api key>

{ "id": "1", "channel": "room", "event": "new", "payload": { "n": 1 } }
```

With the other app commands, the app can send to only some of a channel's members, add people to channels or remove
them, and close every socket of a sign-in session when someone signs out. All commands are idempotent, so the app can
safely retry them. See [App API](#app-api).

### People to app

This path is not part of the relay. Anything that should be saved, like a sent message, goes through the app's own
API, just as it would without the relay. The app checks it, stores it and publishes the result. Nothing a client sends
over the socket reaches the app. The only requests the relay makes to the app are [presence reports](#presence). For
example, sending a message is a request to the app. The app then publishes `message_created` to the conversation, and
the sender's other devices get it too.

### Between people

Events that only matter in the moment, such as typing or call signalling, go from person to person through the relay
without reaching the app. The app lists the events clients may send. Each event has a JSON schema, a size limit and a
rate limit per person. The relay rejects anything else. An app can also set `allow_any` to let every event through,
but we don't recommend it. For example, here is a typing event for `conversations/...` channels:

```json
"typing": {
  "schema": { "type": "object", "properties": { "thread": { "type": "string" } }, "required": ["thread"] },
  "max_bytes": 256, "per_second": 2, "burst": 4
}
```

- A channel event is sent on a joined channel. It reaches everyone joined to that channel, including the sender's other
  devices.
- A direct event is sent on the `relay` topic to one person who shares a channel with the sender. It reaches all of
  that person's devices.
- The app gives the relay each person's block list, and whether they only take direct events from friends. The relay
  drops events these rules don't allow, and the sender is not told.
- The relay adds the sender, the channel or recipient, and the server time to each event. It checks these itself.
  Anything the payload claims is passed on unchanged and never trusted.
- Anonymous sessions can receive events but not send them, except on open channels.

An app can also open some channels, by the start of their names, for rooms where clients talk freely: any event a
member sends reaches the room, anonymous sessions may send too, and members see who else is there. Joining still
takes the app's say. See [Client events](#client-events) and [Open channels](#open-channels).

### Presence

Presence is the only thing the relay reports to the app. It tells the app when a person comes online, goes away or
goes offline, combined over all their devices. Reports are debounced, batched and sent at least once. A report holds
only the person, their status and when it started, never anything a client sent. The relay does not pass this presence
on to other users; the app decides who hears about it. Open channels keep a presence of their own, which clients list
themselves and every member sees. For example, once every socket of `u1` has said it is away, the
app gets:

```json
{ "started": 1795190000000, "changes": [{ "user": "u1", "status": "away", "at": 1795200000000 }] }
```

See [Presence reports](#presence-reports).

## Requirements

- **Multi-tenant.** One relay serves many apps. Each app has its own API keys, ticket keys, allowed origins and limits,
  and its own hub: equal channel names in two apps never meet.
- **Phoenix channels.** Clients speak the Phoenix channels V2 protocol over WebSocket, so stock Phoenix clients work.
  A join is answered from the person's channel list; clients never manage membership.
- **Tickets.** A client connects with a short-lived, single-use ticket the app issues. It names the person or an
  anonymous session, their sign-in session and the channels they belong to. The connection is the session: there is
  no token refresh, and the relay keeps no expiry timers for sockets. A socket ends when the client leaves or the app
  closes it.
- **Interest.** A client may say what it views in a channel; that only narrows delivery, never grants anything.
- **Nothing kept.** No history, no replay, no database, no app logic. The only timers and retries the relay runs are
  those of presence reports and the reconnects to changes services.

<gap>The relay cannot run as several instances sharing connections because clustering is not implemented.</gap>
<gap>The relay cannot drop a half-open connection that never sends again because liveness checks are not implemented.</gap>
<gap>The relay cannot report per-app message counts because metrics are not implemented.</gap>
<gap>Many apps flooding live joins together can still drop the changes connection they share because the changes service cannot refuse one app's registers without blocking the others, which is not implemented.</gap>

## Running

```sh
PROTOBASE_REALTIME_APPS_FILE=apps.json PROTOBASE_REALTIME_ADDR=:4000 go run ./cmd/protobase-realtime
```

| Variable                        | Meaning                                                                          |
| ------------------------------- | -------------------------------------------------------------------------------- |
| `PROTOBASE_REALTIME_APPS_FILE`  | The apps file, required.                                                         |
| `PROTOBASE_REALTIME_ADDR`       | The listen address; `:4000` when unset.                                          |
| `PROTOBASE_REALTIME_SENTRY_DSN` | The DSN of an error tracker that speaks the Sentry protocol; no reporting unset. |

The relay terminates no TLS: run it behind a reverse proxy that does.

### Apps file

The apps file is the JSON file that `PROTOBASE_REALTIME_APPS_FILE` points to. It lists every app the relay serves. The example below
serves one app, `chat`, and the list after it explains each field.

```json
{
  "apps": [
    {
      "id": "chat",
      "api_keys": ["at least 32 characters, any one is valid"],
      "ticket_keys": ["at least 32 characters, any one is valid"],
      "origins": ["chat.example.com"],
      "client_events": {
        "events": {
          "ring": { "schema": { "type": "object" }, "max_bytes": 256, "per_second": 1, "burst": 2 }
        },
        "channels": {
          "conversations": {
            "events": {
              "typing": {
                "schema": { "type": "object", "properties": { "thread": { "type": "string" } }, "required": ["thread"] },
                "max_bytes": 256, "per_second": 2, "burst": 4
              }
            }
          }
        }
      },
      "presence": { "url": "https://chat.example.com/relay/presence", "key": "at least 32 characters", "grace_seconds": 30 },
      "open_channels": { "prefixes": ["rooms:"], "bytes_per_second": 10485760 },
      "changes": "main",
      "limits": { "connections": 10000, "channels_per_ticket": 200, "request_bytes": 65536 }
    }
  ],
  "changes": [
    { "id": "main", "url": "wss://changes.internal/relay", "key_file": "/run/secrets/relay_key" }
  ]
}
```

- `id`: 1 to 64 of `a-z`, `0-9`, `_` and `-`.
- `api_keys`, `ticket_keys`: lists, so a key rotates without downtime: add the new key, move the app over, drop the old.
- `origins`: the browser origins allowed to connect, as host patterns (`*.example.com`) or `scheme://host`. They are the
  only browsers allowed, the relay's own host included, so one relay can answer under several apps' hosts; clients that
  send no `Origin`, such as native apps, are not checked.
- `client_events` (optional): the events signed-in clients may send each other (see below); without it, clients send
  nothing.
  - `events`: the direct events, sent on the `relay` topic, by event name: the event's `schema` (a JSON schema, draft
    2020-12 unless it names another; it may not load other documents), `max_bytes` (the payload's size, at most
    65536), and `per_second` and `burst` (how often one person may send it, over all their sockets).
  - `channels`: the channel events, by resource: the part of the channel's name before the first `/`, so an event on
    `conversations/7` is checked against `channels.conversations.events`. Each resource's `events` takes the same
    fields as above, and a person's rate is counted per resource. An event not declared for the channel's resource is
    refused, as is every event on a channel whose name holds no `/`.
  - `allow_any`: also let through every other valid event name, on any channel and as a direct event, with a 4096-byte
    cap and 10 a second (bursts of 20) per person over all undeclared events. Not recommended: the app then vouches for
    nothing its clients send.
- `open_channels` (optional): opens the channels whose names start with one of `prefixes` (each 1 to 256 bytes); see
  [Open channels](#open-channels). `bytes_per_second` is what the app's open channels may deliver each second, summed
  over all of them: an event or presence change costs its frame's size times the sockets it reaches. Without it, no
  channel is open.
- `presence` (optional): turns on presence reports (see below). `url` receives them, with `key` as the bearer token;
  `grace_seconds` (0 to 3600) is how long a person who closed their last socket still counts as present.
- `changes` (optional): the id of the changes service the app's [live queries](#live-queries) register with; without
  it, live joins get `changes_unavailable`.
- `limits.connections`: open sockets for the app; `channels_per_ticket`: channels one ticket may list;
  `request_bytes`: the largest app command body.

The top-level `changes` (optional) lists the protobase-changes services live queries register with:

- `id`: 1 to 64 of `a-z`, `0-9`, `_` and `-`, as apps name it.
- `url`: the service's `GET /relay` endpoint, a `ws` or `wss` URL.
- `key_file`: a file holding the relay key, 32 bytes as base64url without padding, that the service lists in
  `relay_key_files` for each app that names it here. The relay reads it whenever it loads the apps file.

The relay keeps one connection to each service an app names, for all those apps, never one per app. A connection that
fails is tried again as presence reports are, after a second, then twice as long each time, up to a minute.

The relay reads the file at startup. It rejects unknown fields and a file without an `apps` key. An empty list,
`{"apps": []}`, is valid: the relay then serves no app, so it can start before the first app exists and keep running
after the last one is gone.

On `SIGHUP` the relay reads the file again and swaps in the whole new version, without a restart. The relay does not
watch the file and has no API for configuration, so a changed file takes effect only when the relay gets `SIGHUP`, for
example with `kill -HUP <pid>`. Apps that are still listed keep their sockets, channels and presence, and use changed
keys, origins, client events, presence and limits from the next event on. A changes service whose `url` or key changed,
or that no app names any longer, is disconnected, and its live topics close with `changes_unavailable`. A lower
`limits.connections` only applies to new sockets. Sockets of a removed app close with 1000. If the new file fails to
load, the relay rejects it, keeps serving the apps it had and writes the reason to stderr.

### Health

`GET /health` answers `200` while the relay serves, with no auth and nothing about any app, for a container health
check or an uptime monitor. It checks nothing else. `started` is when the relay started, in milliseconds, so a monitor
sees a restart:

```json
{ "ok": true, "started": 1795190000000 }
```

### Error reporting

With `PROTOBASE_REALTIME_SENTRY_DSN` set, the relay reports its errors to that tracker over the Sentry protocol; a DSN
that does not parse stops startup. It reports:

- an apps file that fails to load, at startup or on `SIGHUP`;
- a panic in a socket or an app command, after which that socket or request ends and the relay serves on;
- an app's presence report that still fails after the relay waited a full minute, once until a report succeeds again;
- a connection to a changes service that still fails after the relay waited a full minute, once until one succeeds
  again.

An event holds the error, its stack, the app id as the `app` tag, the relay's version as the release, and the host and
Go runtime. It never holds a request, its headers or query string, a user, a ticket, a key or a payload.

<gap>The relay cannot keep serving after a panic in an app's presence reporter because recovering that goroutine is not implemented.</gap>

### As a container

The `Dockerfile` builds a static relay into a minimal image that runs as a non-root user, carries CA certificates for
presence reports over https, listens on `:4000` and reads its apps file from `/etc/protobase-realtime/apps.json`:

```sh
docker pull ghcr.io/prototeamhq/protobase-realtime:1.2.3
docker run -p 4000:4000 -v "$PWD/apps.json:/etc/protobase-realtime/apps.json:ro" ghcr.io/prototeamhq/protobase-realtime:1.2.3
docker run --rm ghcr.io/prototeamhq/protobase-realtime:1.2.3 -version   # 1.2.3
```

Each release publishes the image for linux/amd64 and linux/arm64 under its version without the `v`, a prerelease
included; no tag is `latest`, so pin a version, or its digest, which the publishing run prints in its summary. To build
it yourself instead: `docker build --build-arg VERSION=1.2.3 -t protobase-realtime .`

`examples/apps.json` is a minimal apps file to try it with; replace its keys before serving anyone. The image has no
shell, so it declares no health check: probe `GET /health` from outside.

### From a release

Each GitHub release carries the relay prebuilt for Linux, macOS and Windows, so it runs without Go:

| Platform    | Asset                               |
| ----------- | ----------------------------------- |
| Linux x64   | `protobase-realtime-linux-amd64`       |
| Linux arm64 | `protobase-realtime-linux-arm64`       |
| macOS x64   | `protobase-realtime-darwin-amd64`      |
| macOS arm64 | `protobase-realtime-darwin-arm64`      |
| Windows x64 | `protobase-realtime-windows-amd64.exe` |

An asset downloads from `https://github.com/PrototeamHQ/protobase-realtime/releases/download/v<version>/<asset>`, and
`SHA256SUMS` beside it holds every asset's SHA-256 digest in `sha256sum` format:

```sh
base=https://github.com/PrototeamHQ/protobase-realtime/releases/download/v1.2.3
curl -fL -O "$base/protobase-realtime-linux-amd64" -O "$base/SHA256SUMS"
sha256sum -c --ignore-missing SHA256SUMS
chmod +x protobase-realtime-linux-amd64 && ./protobase-realtime-linux-amd64 -version   # 1.2.3
```

## Tickets

A ticket is a JWT signed with HS256 by one of the app's ticket keys; any stock JWT library issues it.

| Claim       | Meaning                                                                       |
| ----------- | ----------------------------------------------------------------------------- |
| `iss`       | The app id.                                                                   |
| `sub`       | The person's id. Absent for an anonymous session.                             |
| `anonymous` | `true` for an anonymous session, which has no `sub`.                          |
| `sid`       | The sign-in session (or the anonymous session's id), as `sessions/close` names it. |
| `jti`       | A random id. Each ticket connects once.                                       |
| `exp`       | Expiry, at most 120 seconds ahead.                                            |
| `channels`  | The channels the person belongs to.                                           |
| `blocked`   | Optional: people whose events never reach this person, at most 1000.          |
| `friends_only` | Optional: `true` when this person takes direct events from `friends` only. |
| `friends`   | Optional: the people whose direct events reach a `friends_only` person, at most 1000. |
| `live_only` | Optional: `true` for a person's socket that only follows [live queries](#live-only-sockets); it lists no `channels` and no rules. |

The ticket travels in the socket URL, which proxies cap in length: for long `blocked` or `friends` lists, send them
with `people/rules` once the person is connected.

Every connection, reconnects included, needs a fresh ticket. The Phoenix client's `params` may be a function, called on
each connect: keep a fresh ticket from the app ready for it.

## App API

Each command is a `POST` with a JSON body and `Authorization: Bearer <api key>`; `{app}` is the app id. A wrong key and
an unknown app both get `401`. A refused request gets `400` (or `413` over `request_bytes`) with
`{"error": "<code>", "message": "<why>"}`. A command reports how many open sockets it reached, `{"sockets": 2}`;
reaching none is no error.

### `POST /apps/{app}/publish`

```json
{ "id": "msg-42", "channel": "room:1", "users": ["u1"], "event": "message_created", "payload": { "id": 42 }, "about": "thread:7" }
```

Sends `[null, null, channel, event, payload]`, the same bytes to every socket joined to `channel`.

- `id` (required, at most 128 bytes): a repeat of the same `id` within 10 minutes sends nothing again and answers
  `{"sockets": 0, "duplicate": true}`.
- `users` (optional): only these people's sockets. A direct message goes to a channel every ticket lists, narrowed to
  the recipient.
- `channel`: 1 to 256 bytes, not `relay` or `phoenix`, the relay's and the protocol's own topics, and not starting
  with `live:`, which [live queries](#live-queries) use.
- `event`: 1 to 64 bytes, not `heartbeat`, `interest`, `presence`, `presence_track`, `presence_untrack`,
  `presence_state`, `presence_diff`, `client_event` or `phx_*`.
- `payload`: a JSON object.
- `about` (optional): only sockets that declared no interest, or declared this key.

### `POST /apps/{app}/channels/add` and `/channels/remove`

```json
{ "channel": "room:1", "users": ["u1"], "sessions": ["anon-9"] }
```

Changes the channel list of the people's (or sessions') open sockets. Removing closes the channel on sockets that
joined it with `phx_close`. Tickets issued later carry the app's own list.

`"send": false` on `channels/add` adds the people receive-only: they join and hear the channel, but every client event
and presence track they send on it is refused with `receive_only`. Adding them again without it lets them send. A
ticket's channels always let their people send, so give receive-only channels with `channels/add` only.

### `POST /apps/{app}/sessions/close`

```json
{ "session": "s-123" }
```

Closes every socket of the sign-in session with close code `1000`, which Phoenix clients take as final, and refuses
tickets for the session for 120 seconds, so one issued before the close cannot reopen it. The person's other sessions
stay open.

### `POST /apps/{app}/people/rules`

```json
{ "user": "u1", "blocked": ["u7"], "friends_only": true, "friends": ["u2", "u3"] }
```

Replaces the delivery rules of the person's open sockets, as the ticket's claims of the same names set them. Tickets
issued later carry the app's own rules. Lists hold at most 1000 people.

## Presence reports

With `presence` set, the relay posts to its `url`, with `Authorization: Bearer <key>`:

```json
{ "started": 1795190000000, "changes": [{ "user": "u1", "status": "away", "at": 1795200000000 }] }
```

- A person is `online` while one of their sockets is, `away` while every socket said it is away, and `offline` once
  they had no socket for `grace_seconds`; `at` is when the status began (milliseconds). A phone that drops and
  reconnects within the grace is never reported offline.
- A status is reported once it held for 2 seconds, so a quick flap is not reported at all, and only when it differs
  from what the app last accepted. Changes are batched, at most 500 to a request.
- A report is sent until the app answers `2xx`, at least once: after a failure the relay waits twice as long as before,
  up to a minute, before it tries again. Each change carries its own `at`, so a repeat is harmless.
- `started` is when the relay started. When it changes, the relay restarted and lost what it knew: people it has not
  reported since are offline.
- Anonymous sessions and [live-only sockets](#live-only-sockets) have no presence.

## Client protocol

Connect to `wss://<relay>/socket/websocket?vsn=2.0.0&ticket=<ticket>`; with phoenix.js:

```js
const socket = new Socket("wss://relay.example.com/socket", { params: () => ({ ticket: nextTicket }) })
```

Frames are Phoenix V2 JSON text frames, `[join_ref, ref, topic, event, payload]`; binary frames close the socket.

| Client sends                         | Relay answers                                                                 |
| ------------------------------------ | ----------------------------------------------------------------------------- |
| `heartbeat` on `phoenix`             | `ok`.                                                                         |
| `phx_join` on a channel              | `ok` when the channel is in the person's list, else `error` `unauthorized`. An optional `{"viewing": [...]}` declares interest. On an open channel, the presence state follows. |
| `presence_track` `{...}` on an open channel | `ok`; lists or replaces the socket's presence there. See [Open channels](#open-channels). |
| `presence_untrack` on an open channel | `ok`; takes the socket's presence off.                                       |
| `phx_leave`                          | `ok`.                                                                         |
| `interest` `{"viewing": [...]}`      | `ok`; replaces what the socket views in that channel (at most 32 keys of 128 bytes). |
| any other event on a joined channel  | A channel event, below.                                                       |
| `phx_join` on `relay`                | `ok` for a signed-in person, else `error` `receive_only`. The relay topic carries direct events and presence. |
| `phx_join` on `live:<id>` `{"live": "<token>"}` | A live query, below.                                              |
| `presence` `{"status": "away"}` on `relay` | `ok`; `away` before the client is suspended, `online` when it is back.    |
| any other event on `relay`, `{"to": "u2", "payload": {...}}` | A direct event, below.                            |
| anything on a channel not joined     | `error` `unmatched topic`.                                                    |

The relay closes a socket with `1001` when it shuts down and `1013` when the socket falls too far behind; Phoenix
clients reconnect after both.

### Client events

A signed-in person's channel event on a joined channel reaches the channel's other joined sockets, the sender's other
devices included, but not the sending socket. A direct event on the relay topic reaches every socket of the person
named in `to` that joined the relay topic, when the sender shares a channel with them. Both arrive as:

```json
[null, null, "conversations/7", "client_event", { "from": { "user": "u1", "connection": "Zk3..." }, "channel": "conversations/7", "at": 1795200000000, "event": "typing", "payload": { "...": "as sent" } }]
[null, null, "relay", "client_event", { "from": { "user": "u1", "connection": "Zk3..." }, "to": "u2", "at": 1795200000000, "event": "ring", "payload": { "...": "as sent" } }]
```

`from.user`, `channel`, `to` and `at` (milliseconds) are set by the relay; `from.user` is absent when an anonymous
session sent on an open channel. `from.connection` is an id the relay minted for the sending socket, never the sign-in
session. Nobody whose `blocked` list names the sender gets their events,
and a `friends_only` person gets direct events from `friends` only; the sender is not told. A refusal is an `error`
reply with one of these reasons, and a refused event reaches nobody:

| Reason              | When                                                                               |
| ------------------- | ---------------------------------------------------------------------------------- |
| `receive_only`      | The session is anonymous, and the channel is not open or the app declared the event; or the app added the socket to the channel with `"send": false`. |
| `invalid_event`     | The event is reserved or longer than 64 bytes.                                     |
| `event_not_allowed` | The app did not declare the event for the channel's resource, or as a direct event, does not allow any, and the channel is not open. |
| `too_large`         | The payload is over the event's `max_bytes`, or over 256 KiB on an open channel.   |
| `rate_limited`      | The person sent the event more often than its rate, counted over all their sockets; on an open channel, the channel or the app is over its limit. |
| `invalid_payload`   | The payload does not match the event's schema.                                     |
| `invalid_direct`    | A direct event is not `{"to": "<person>", "payload": {...}}`.                      |
| `unreachable`       | The sender shares no channel with the person, or the person has no socket open.    |

An event that fails its schema still counts against the rate, so a flood of invalid events stays cheap.

### Open channels

A channel whose name starts with one of the app's `open_channels` prefixes is open. Joining it still needs the
person's channel list, from the ticket or `channels/add`, which also takes anonymous sessions by `sessions`. On an open
channel, every joined socket, an anonymous session's included, may send any event that is valid and not declared for
the channel's resource, and it arrives as a channel event. An event the app declared keeps its declaration, so opening
a channel never loosens one, and is held to the limits below as well. Channels that are not open keep only their declared events.

Open channels are held to fixed limits, and the app to its own budget, so one busy room or app cannot starve the rest:

- A payload is at most 256 KiB.
- One channel takes 100 events a second, in bursts of 100, summed over all its senders. Leaving and joining again
  does not refill it.
- Everything the app's open channels deliver comes from its `bytes_per_second`. An event that would take more than
  is left is refused with `rate_limited` and reaches nobody; one that costs more than `bytes_per_second` is always
  refused.

#### Presence on open channels

Each socket joined to an open channel may list its presence there with a payload of its own, in the shape Phoenix
Presence sends, which Phoenix's and compatible clients decode. A join may name the key the socket's presence is
listed under, at most 128 bytes and none of the names every JavaScript object has, such as `constructor` or
`__proto__`, on which Phoenix clients fail; without one, it is the socket's `from.connection` id. Otherwise, like a
payload, the key is what the client says, never checked:

```json
["1", "1", "sb:room", "phx_join", { "presence": { "key": "ann" } }]
["1", "2", "sb:room", "presence_track", { "name": "Ann" }]
```

The join's `ok` is followed by the channel's state, and every change after it reaches each socket that got the
state, the tracking socket included. A change lists the presences that joined and those that left, both always
present; a track that replaces the socket's presence lists the new one under `joins`, with `phx_ref_prev`, and the old
one under `leaves`. `phx_ref` is set by the relay, and a client's own `phx_ref` or `phx_ref_prev` is dropped:

```json
[null, null, "sb:room", "presence_state", { "ann": { "metas": [{ "phx_ref": "Ab3...", "name": "Ann" }] } }]
[null, null, "sb:room", "presence_diff", { "joins": { "ann": { "metas": [{ "phx_ref": "Ab3...", "name": "Ann" }] } }, "leaves": {} }]
```

A presence leaves on `presence_untrack`, when the socket leaves or joins the channel again, when the app removes it
from the channel, and when the socket closes for any reason. A track takes one event from the channel's rate, and its
change's delivery comes from the app's budget, as an event's does; a join's state comes from the budget too, and a
join the budget cannot cover gets `error` `rate_limited`. A leave is always sent, and the next delivery the budget
pays for pays for it too. A socket that joined a channel before a reload opened it tracks only once it joined again. A
track is refused with:

| Reason               | When                                                               |
| -------------------- | ------------------------------------------------------------------ |
| `event_not_allowed`  | The channel is not open.                                           |
| `receive_only`       | The app added the socket to the channel with `"send": false`.      |
| `too_large`          | The payload is over 10 KiB.                                        |
| `too_many_presences` | 1000 sockets are present on the channel already, or the channel's state would grow past what `bytes_per_second` delivers to one joining socket. |
| `not_joined`         | The socket joined the channel before it was open.                  |
| `rate_limited`       | The channel's rate or the app's budget is spent.                   |

A join refuses a key it does not take with `invalid_presence_key`. This presence is the channel's own: it is never
reported to the app, and the app's [presence reports](#presence-reports) are unchanged.

### Live queries

A page subscribes to what it read on the same socket. A list or record read with `Prefer: live` returns a live token
in its `Protobase-Live` header, and the client joins a topic of its own choosing that starts with `live:`, one per
query, with that token:

```json
["3", "3", "live:messages-1", "phx_join", { "live": "eyJhbGciOiJkaXIiLCJlbmMiOiJBMjU2R0NNIn0..." }]
```

The token is a JWE (`dir`, `A256GCM`) sealed with a key derived from one of the app's ticket keys: HKDF-SHA-256 of
the key, without salt, with the info `protobase live token`. The relay opens it and checks that `iss` is the socket's
app and that `exp` lies ahead. A person's token must name the socket's person in `sub` and its sign-in session in
`sid`, so a copied token is useless on another socket. A visitor's token has `anonymous: true`, no `sub` and no `sid`,
and joins only on an anonymous socket. The read's `subs`, `fields` and `snapshot` are not the relay's to read: it
passes them on to the app's changes service as they are. So it does with `access`, an optional string a token of
either kind may carry for the app's changes service, such as a mark of the access rules the read ran under; the relay
sends it in the register only when the token has one, and refuses a token whose `access` is not a string.

The `exp` bounds only the join: a joined query lasts until one of the ends below, however long ago its token expired,
so a page never reads again, and wakes a sleeping app, just because its token aged. A join again, with or without a
cursor, is a new join and needs a token whose `exp` still lies ahead.

An accepted join answers `ok` and registers the query with the app's changes service, from the read's `snapshot`, or,
when the join gives a `cursor`, after that cursor:

```json
["3", "3", "live:messages-1", "phx_join", { "live": "eyJhbGciOiJkaXIi...", "cursor": "1r-yly3RT3ZH..." }]
```

Each change the query matches arrives on its topic, one frame per transaction, with the entry as the changes service
shaped it. Its `cursor` is where the query resumes after it:

```json
["3", null, "live:messages-1", "change", { "id": "Zk3...", "cursor": "6i0cBOQCb9Jo...", "changes": [
  { "resource": "messages", "operation": "insert", "key": { "id": "2" }, "new": { "body": "two" },
    "subscriptions": [{ "id": 0, "effect": "enter" }] }] }]
```

`id` is the relay's own id of the registration. A topic ends in one of these ways:

| How                                    | The client gets                                     | Then                                         |
| -------------------------------------- | --------------------------------------------------- | -------------------------------------------- |
| The client leaves, or its socket closes, also by `sessions/close` | nothing more                 | The query is unregistered.                    |
| The service no longer holds every change since the start | `phx_close` `{"reason": "gap"}`   | Read again, and join with the new token.     |
| The app revoked the token's session    | `phx_close` `{"reason": "revoked"}`                 | The query is over.                           |
| The service refused the registration   | `phx_close` `{"reason": "refused"}`                 | Read again; a fresh token may be accepted.   |
| A reload disconnected the changes service, as its `url` or key changed or no app names it any longer | `phx_close` `{"reason": "changes_unavailable"}` | Read again, and join with the new token. |
| The connection to the service dropped  | nothing                                             | The relay registers the query again after its last cursor once the service is back, and its changes go on. |

A join on a topic already joined replaces its query, from the join's own token and cursor.

A join is refused with one of these reasons:

| Reason                  | When                                                                            |
| ----------------------- | ------------------------------------------------------------------------------- |
| `invalid_live_token`    | The payload holds no token, or the token does not open or is not for this socket. |
| `invalid_cursor`        | The cursor is longer than 512 bytes.                                            |
| `changes_unavailable`   | The token is valid, but the app names no changes service.                      |
| `too_many_live_queries` | The socket holds 100 live topics already.                                       |
| `rate_limited`          | The socket joined live topics more often than 10 a second, in bursts of 100, or 1024 of the app's live queries still wait to reach its changes service. A topic already joined keeps its query. |

### Live-only sockets

A ticket with `live_only: true` opens a socket that only follows live queries, such as a backend script that follows an
app's changes with a person's key. It names the person in `sub` and the session in `sid` as any ticket does, and its
live tokens must name the same, but it is not that person's device: it is never reported to the app's presence, the
app's commands never reach it by person or add it to a channel, and `sessions/close` still closes it. A ticket that is
also `anonymous` or lists `channels`, `blocked`, `friends_only` or `friends` is invalid.

The socket may send only `heartbeat` on `phoenix`, and `phx_join` and `phx_leave` on `live:` topics, answered as on any
socket. Everything else, a join of a channel or of `relay` included, is refused with `error` `live_only`:

```json
["1", "1", "relay", "phx_reply", { "response": { "reason": "live_only" }, "status": "error" }]
```

### Server-sent events

A client behind a proxy that blocks WebSockets connects over server-sent events instead, with the same frames, ticket,
origins and limits. Stock phoenix.js has no such transport; protobase's client brings one.

1. `GET /socket/sse?vsn=2.0.0&ticket=<ticket>` with `Accept: text/event-stream` opens the stream. Its first event is
   `connection`, `{"connection": "<id>", "secret": "<secret>"}`. Each frame from the relay then comes as one unnamed
   event, and a comment line comes every 25 seconds so proxies keep the stream open.
2. `POST /socket/sse/<id>` with the secret in `X-Connection-Secret` sends one frame, or a JSON array of frames, and
   answers `204`. A wrong secret or an unknown id gets `404`, a body over the socket's frame limit `413`, and a malformed
   frame `400`, which also ends the stream.
3. A close the client takes as final ends the stream with a `close` event, `{"code": 1000, "reason": "..."}`. Any other
   ending only ends the stream, and the client reconnects with a new ticket.

`tests/testdata/sse-stream.txt` is a stream recorded by the integration tests, for client transports to replay.

## Development

```sh
npm ci --prefix tests/phoenixjs   # the stock Phoenix client the integration tests use
go vet ./... && go test ./...
```

Unit tests sit next to the code; `tests/` holds the integration tests, which serve the relay and connect real
WebSocket clients, phoenix.js among them, and server-sent event clients. Live queries are tested against the changes
service's side of sessions recorded from the real protobase-changes, in [`tests/relay-sessions/`](tests/relay-sessions),
which say where they came from.

### Releasing

Pull request titles follow [Conventional Commits](https://www.conventionalcommits.org), such as `fix: ...`,
`feat: ...` or `feat!: ...` for a breaking change, as `.github/workflows/pr-title.yml` checks: a pull request lands
squash-merged under its title with each commit's message as a `* ` item of the body, or, with a single commit, under
that commit's message, which then follows Conventional Commits too. Every push to `main` that holds a fix, feature or
breaking change since the last release is released by `.github/workflows/release.yml`. Once the checks pass, it computes the next version from those
commits with `scripts/release/main.mjs` (below 1.0 a breaking change bumps the minor and anything else the patch),
creates the tag `vX.Y.Z` at the pushed commit, builds every asset with `scripts/build-release.sh`, checks them against
`SHA256SUMS` and creates the release `vX.Y.Z` with them attached, using only the workflow's own token. Running it by
hand on `main` without a tag releases `main`'s head the same way; with an existing tag, for example
`gh workflow run release.yml --ref main -f tag=v1.2.3`, it publishes that tag's release and image again, each refusing
one already published. Pushing a tag `vX.Y.Z` from `main` releases it too, and a tag such as `v1.3.0-rc.1` makes a
prerelease. The assets are `protobase-realtime-<GOOS>-<GOARCH>` (`.exe` on Windows) for linux/amd64, linux/arm64,
darwin/amd64, darwin/arm64 and windows/amd64, plus `SHA256SUMS`, each at
`https://github.com/PrototeamHQ/protobase-realtime/releases/download/v<version>/<asset>`. Pull requests run the same build and
check, publishing nothing.

A pushed tag runs `.github/workflows/image.yml`, and a release the workflow tags calls it, which pushes the container
image `ghcr.io/prototeamhq/protobase-realtime:<version>` for linux/amd64 and linux/arm64 with the workflow's own token
and refuses a version already published. Running it by hand with an existing tag publishes that tag. Pull requests
build both platforms, pushing nothing.

The next version and the release script's tests:

```sh
npm ci --prefix scripts/release
node scripts/release/main.mjs && node --test scripts/release/*.test.mjs
```

The release build and check, as pull requests run them:

```sh
scripts/build-release.sh 0.0.0-dev /tmp/release && (cd /tmp/release && sha256sum -c SHA256SUMS)
```

## License

Apache-2.0, see [LICENSE](LICENSE).
