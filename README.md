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

Variant identities use a versioned, reversible field-value encoding. The current `v2` envelope is `{"version":"v2","key":<sha256>,"fields":[{"name":...,"values":[...]}]}`. The envelope keeps the three field shapes apart: an absent field (no entry), a present empty value (an entry with an empty `values` list) and repeated lines for one field (several entries in `values`). The legacy `v1` on-disk shape was a bare array of `{name, values}` objects with no version marker. Readers accept both encodings; every new write emits `v2`. The fingerprint hashing is unchanged, so a variant keeps the same `key` across encodings and existing journal references still resolve.

`events.v1.jsonl` records request outcomes, the selected and delivered generations, logical origin attempts, measured connection times and publication receipts. Each subject optionally carries `identity_version` (`v1` or `v2`); events written before the migration omit it and are treated as `v1`. Sequence numbers continue on reopen. Use the admin listener only from the same trusted local environment as the proxy. Requests and stored metadata can contain application data.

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
| `varydock migrate -cache-dir ./var` | Convert legacy v1 variant identities to the versioned v2 encoding |

For a consistent multi-file audit or inventory, stop the writer first. A checkpoint keeps the original manifest and journal encoding. Add `-retained` to include inactive objects. The checkpoint directory can itself be opened by `serve`.

### Identity encoding migration

Run `varydock migrate` with the writer stopped. It transcodes one manifest at a time and replaces each file atomically, so a cache containing both v1 and v2 records stays readable throughout. The migration is idempotent: manifests already on v2 are skipped, and an interrupted run can be retried without ever turning one variant into two. Variant fingerprints, generations and body references are preserved byte-for-byte, so after reopening the same request still selects the original body and validator. Old journal events that only contain a bare v1 identity continue to reconcile under `audit`, which reports `identity_v1_references` and `identity_v2_references` separately; new events always record the encoding version they were written with.

## Test and demo

```sh
go test ./...
go test -race ./...
go test -run '^$' -bench 'Benchmark(HotRevalidate|WideVariantHit|LargeObject)$' -benchtime=12x -benchmem ./request
python3 examples/demo.py --binary /tmp/varydock --out /tmp/varydock-demo
```

The demo uses a loopback origin, writes native v1 files, interrupts a single publication before its manifest is replaced, then reopens the same cache with a second proxy process. It also exercises an origin byte range. Use a new output directory per run.

The optional `-controls` switch enables the separate admin listener's fixture operations. Start with an RFC3339 `-clock` and advance it with `POST /v1/clock` and JSON `{"advance_seconds":35}`. Arm a one-shot local fault with `POST /v1/fault` and JSON `{"point":"before-manifest","action":"fail","kind":"refresh","target":"/page"}`. The action can also be `pause`. Read the armed or reached point with GET and release it with DELETE. `POST /v1/collect` accepts `{"apply":false}` for a preview or `true` to collect unreachable bodies.
