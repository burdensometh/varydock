# VaryDock

VaryDock is a Linux HTTP cache proxy for a single loopback origin. Its public listener accepts origin-form GET and HEAD requests. A separate optional loopback listener exposes cache age, representation history and operator controls.

## Run

```sh
go build -trimpath -o /tmp/varydock ./cmd/varydock
/tmp/varydock serve \
  -origin http://127.0.0.1:9000 \
  -listen 127.0.0.1:8080 \
  -admin 127.0.0.1:8081 \
  -cache-dir ./var
curl -i -H 'Accept-Language: en' http://127.0.0.1:8080/page
curl -fsS http://127.0.0.1:8081/v1/status
```

Start the origin first. The proxy prints one JSON readiness line with the bound addresses. Use port 0 to obtain an available address. The same origin URL and cache directory identify representations across process restarts. The cache directory allows one writer at a time. The project uses the Go standard library and Go 1.24.

To load serve options from a file, pass `serve -config settings.json`. JSON fields have the same names as flags, with numbers and booleans as native JSON values and durations as strings. A relative profile `cache-dir` is resolved next to the profile. Explicit flags take precedence. Use `serve -h` for all capacity, transport and listener options.

## HTTP behavior

- A cacheable 200 GET creates a v1 representation for the full request target, including the query, and the origin's Vary field set. Field values retain their order and are matched exactly after trimming outer spaces and tabs. Absent fields and present empty fields have distinct identities.
- Shared freshness uses `s-maxage`, `max-age` or `Expires`. Age includes the origin Date/Age, response delay and time resident in the cache. A stale GET can revalidate with ETag or Last-Modified. A matching 304 updates freshness metadata and keeps the same body digest. An unusable 304 triggers a complete origin fetch.
- A fresh representation can answer a HEAD or client conditional request. A HEAD that goes upstream returns the origin's headers and stays read-only. Authorization, Cookie, Range and unsupported client preconditions go to the origin. Responses marked private or no-store and responses setting cookies are excluded from shared storage.
- `X-Varydock-Cache` reports the delivery outcome. `Cache-Status` adds the forwarding reason and status or the remaining lifetime where available. At the configured capacity, the proxy queues a bounded number of requests and replies with 503 if admission fails.
- V1 uses bounded full-body buffering and a narrow end-to-end metadata merge for origin 304. Other protocol modes include a fixed HTTP loopback origin, no redirect following, no stale-on-error delivery, origin handling of byte ranges, and conservative retirement after observing a new Vary field set.

## State and operations

`manifests/` contains revisioned JSON files keyed by origin and request target. Each active record includes the ordered Vary selection values, received response headers and times, and a SHA-256 body reference. `objects/` contains the actual response bytes by digest. A body is synced before the new manifest is published by atomic replacement. An origin 304 can publish a new generation using the same object. A previous body can remain on disk until collection.

`events.v1.jsonl` records request outcomes, the selected and delivered generations, logical origin attempts, measured connection times and publication receipts. Sequence numbers continue on reopen. Use the admin listener only from the same trusted local environment as the proxy. Requests and stored metadata can contain application data.

| Entry point | Result |
| --- | --- |
| `GET /v1/health` | Journal readiness and latest synced sequence |
| `GET /v1/status` | Cache and request counters |
| `GET /v1/storage?target=/page` | Current representation inventory, Age and policy |
| `GET /v1/events?limit=20` | Recent v1 events |
| `GET /v1/report?target=/page` | Aggregated outcomes, attempts and transport time |
| `varydock inspect -cache-dir ./var -objects` | Raw decoded v1 manifests and object list |
| `varydock inventory -cache-dir ./var -disk` | Current age and estimated physical storage |
| `varydock audit -cache-dir ./var` | Cross-check manifests, objects and journal. Issues exit with status 3 |
| `varydock report -cache-dir ./var` | Offline summary from the native v1 event journal |
| `varydock replay -cache-dir ./var` | Offline decision and outcome summaries |
| `varydock checkpoint -cache-dir ./var -out ./saved` | Snapshot a stopped writer's active v1 state and journal |
| `varydock diff -from ./saved -to ./var` | Compare representation revisions, headers and object references |
| `varydock collect -cache-dir ./var` | List unreachable objects. Pass `-apply` with the server stopped to remove them |
| `varydock archive -cache-dir ./var -out ./deliveries` | Export completed HTTP deliveries into a portable, self-contained archive |
| `varydock archive-list -archive ./deliveries` | List archived deliveries, or show one with `-sequence N` (add `-body`) |
| `varydock archive-verify -archive ./deliveries` | Self-contained integrity check; issues exit with status 3 |

For a consistent multi-file audit or inventory, stop the writer first. A checkpoint keeps the original manifest and journal encoding. Add `-retained` to include inactive objects. The checkpoint directory can itself be opened by `serve`.

## Delivery archive

`archive` turns the request journal into a portable, self-contained record of the deliveries the proxy actually completed. The journal is the authority for request sequence numbers, so each archived delivery is keyed by its sequence.

- A delivery is archived only when the request wrote a complete response backed by a stored representation. Each delivery keeps the response status, the end-to-end header fields in stored order, the variant and generation, and a content-addressed body object under `objects/`. HEAD requests and 204/304 responses are stored without a body.
- Objects are copied once by SHA-256 and re-verified on read, so the archive is a frozen snapshot. Later representation generations, retirements and `collect` in the source cache never change an archived delivery, and the archive reads without the origin or the live cache.
- Requests that did not complete a stored delivery stay discoverable but never count as one. They are listed as `unrecordable` with a reason: origin/capacity failures (`uncompleted`), downstream disconnects (`canceled`), bypassed or non-stored responses (`not-stored`), and generations already superseded or collected before export (`generation-unavailable`). Their full origin exchange trail is in `attempts.v1.jsonl`.
- Export is resumable and idempotent. Re-running `archive` over the same destination takes an advisory lock, skips sequences already present, rebuilds any corrupt or missing object or delivery file, and never lists a completed sequence more than once. `index.json` is replaced atomically as the progress marker; `archive-verify` cross-checks the index, every delivery and every object hash without consulting the source.

## Test and demo

```sh
go test ./...
go test -race ./...
go test -run '^$' -bench 'Benchmark(HotRevalidate|WideVariantHit|LargeObject)$' -benchtime=12x -benchmem ./request
python3 examples/demo.py --binary /tmp/varydock --out /tmp/varydock-demo
```

The demo uses a loopback origin, writes native v1 files, interrupts a single publication before its manifest is replaced, then reopens the same cache with a second proxy process. It also exercises an origin byte range. Use a new output directory per run.

The optional `-controls` switch enables the separate admin listener's fixture operations. Start with an RFC3339 `-clock` and advance it with `POST /v1/clock` and JSON `{"advance_seconds":35}`. Arm a one-shot local fault with `POST /v1/fault` and JSON `{"point":"before-manifest","action":"fail","kind":"refresh","target":"/page"}`. The action can also be `pause`. Read the armed or reached point with GET and release it with DELETE. `POST /v1/collect` accepts `{"apply":false}` for a preview or `true` to collect unreachable bodies.
