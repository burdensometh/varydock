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

`manifests/` contains revisioned v1 JSON files keyed by origin and request target. Each active record includes the ordered Vary selection values, received response headers and times, and a SHA-256 body reference. `objects/` contains the actual response bytes by digest. A body is synced before the new manifest is published by atomic replacement. An origin 304 can publish a new generation using the same object. A previous body can remain on disk until collection.

Resources can also use the independently verifiable **v2 segmented layout** under `segments/<resource-key>/`. An `index.json` names every segment with its record count, variant keys and payload digest, and each `<n>.json` is a self-contained envelope carrying one segment of records plus the SHA-256 of its canonical payload. A segment can therefore be opened and verified on its own: a bad segment is attributed to its resource and segment number, never silently merged into a delivered representation, and sibling resources keep serving. A resource with no fully selectable representation after a verification failure falls back to the origin on a normal request; an `only-if-cached` request fails with 504 and makes no origin call.

Migration from v1 to v2 is incremental and resumable. Segment files are written and verified before the index is atomically published, and the v1 manifest is removed only after that index is durable. An interrupted conversion leaves both formats readable; on reopen v2 is authoritative and re-running migration reuses verified segments and finishes the same conversion. Every record field, variant key, header, timing and body reference is preserved. A resource emptied by retirement or removal of its last variant returns to a single v1 file, keeping its revision counter.

`events.v1.jsonl` records request outcomes, the selected and delivered generations, logical origin attempts, measured connection times and publication receipts. Sequence numbers continue on reopen. Use the admin listener only from the same trusted local environment as the proxy. Requests and stored metadata can contain application data.

| Entry point | Result |
| --- | --- |
| `GET /v1/health` | Journal readiness and latest synced sequence |
| `GET /v1/status` | Cache and request counters, including segmented and corrupt resource counts |
| `GET /v1/storage?target=/page` | Current representation inventory, Age and policy |
| `GET /v1/corruptions` | Resources whose segmented metadata failed, located to the bad segment |
| `GET /v1/events?limit=20` | Recent v1 events |
| `GET /v1/report?target=/page` | Aggregated outcomes, attempts and transport time |
| `POST /v1/migrate` | Convert v1 resources to v2 segments (all, or one via target/origin) |
| `varydock inspect -cache-dir ./var -objects` | Raw decoded manifests from either format and object list |
| `varydock inventory -cache-dir ./var -disk` | Current age and estimated physical storage |
| `varydock audit -cache-dir ./var` | Cross-check manifests, segments, objects and journal. Issues exit with status 3 |
| `varydock report -cache-dir ./var` | Offline summary from the native v1 event journal |
| `varydock replay -cache-dir ./var` | Offline decision and outcome summaries |
| `varydock migrate -cache-dir ./var` | Offline v1-to-v2 conversion, resumable and safe to re-run |
| `varydock checkpoint -cache-dir ./var -out ./saved` | Snapshot a stopped writer's active state and journal |
| `varydock diff -from ./saved -to ./var` | Compare representation revisions, headers and object references |
| `varydock collect -cache-dir ./var` | List unreachable objects. Pass `-apply` with the server stopped to remove them |

For a consistent multi-file audit or inventory, stop the writer first. A checkpoint keeps each resource's native encoding (v1 file or v2 segment directory) and journal encoding. Add `-retained` to include inactive objects. The checkpoint directory can itself be opened by `serve`.

## Test and demo

```sh
go test ./...
go test -race ./...
go test -run '^$' -bench 'Benchmark(HotRevalidate|WideVariantHit|LargeObject)$' -benchtime=12x -benchmem ./request
python3 examples/demo.py --binary /tmp/varydock --out /tmp/varydock-demo
```

The demo uses a loopback origin, writes native v1 files, interrupts a single publication before its manifest is replaced, then reopens the same cache with a second proxy process. It also exercises an origin byte range. Use a new output directory per run.

The optional `-controls` switch enables the separate admin listener's fixture operations. Start with an RFC3339 `-clock` and advance it with `POST /v1/clock` and JSON `{"advance_seconds":35}`. Arm a one-shot local fault with `POST /v1/fault` and JSON `{"point":"before-manifest","action":"fail","kind":"refresh","target":"/page"}`. The action can also be `pause`, and the kind may be `migrate` to interrupt a v2 conversion and demonstrate that it resumes. Read the armed or reached point with GET and release it with DELETE. `POST /v1/collect` accepts `{"apply":false}` for a preview or `true` to collect unreachable bodies. `POST /v1/migrate` accepts no body (convert every v1 resource) or `{"target":"/page"}` / `{"origin":"http://host"}` for one resource, and `GET /v1/corruptions` lists any failed segmented manifests.
