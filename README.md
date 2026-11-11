# tcp-shadow-proxy

[![ci](https://github.com/malviska/tcp-shadow-proxy/actions/workflows/ci.yml/badge.svg)](https://github.com/malviska/tcp-shadow-proxy/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/go-1.23%2B-00ADD8)
![dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-brightgreen)
[![license](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

A TCP proxy in Go that **mirrors live traffic to staging ("shadow") servers** while the
real ("primary") server keeps serving the client. Shadows can never slow down or break
the primary path.

```mermaid
flowchart LR
    C[Client / device] <-->|bytes + replies| P{{shadowproxy}}
    P <-->|relay: round-robin + failover| A[(Primary A)]
    P <-.-> B[(Primary B)]
    P -->|copy of client bytes, replies discarded| S1[(Shadow: staging)]
    P -->|copy| S2[(Shadow: canary)]
```

## Why

Testing a new release of a TCP protocol server is hard when the clients are devices in
the field. You can't point them at staging, and synthetic traffic never covers every
firmware quirk. With shadowing, devices connect to the proxy once. After that, every new
build of the server can be checked against **real production traffic**. Run it as a
shadow, compare its output with production's, and promote it when it matches.

I wrote the first version as a personal project and then used it at work, to test new
releases of a GPS-tracking platform's protocol gateways against live device traffic.
This repository is a from-scratch rewrite, driven by what using that first version
taught me; see [Lessons from v1](#lessons-from-v1).

## Guarantees

Each guarantee has a test that would fail without it.

| Guarantee | Test |
|---|---|
| The client only ever receives bytes from its primary; shadow replies are read and discarded | `TestMirrorsClientBytesAndDiscardsShadowReplies` |
| Each shadow receives exactly the bytes the primary accepted, in order | `TestConcurrentSessionsKeepStreamsIntact` |
| A stalled shadow never slows the client, even with a long write timeout | `TestStalledShadowDoesNotBlockClient` |
| An unreachable shadow never affects the client | `TestUnreachableShadowDoesNotAffectClient` |
| A shadow that stops reading is given up after `shadow_write_timeout` | `TestStalledShadowIsGivenUpAfterWriteTimeout` |
| Shadow queues are capped in bytes and enqueueing never blocks | `TestShadowQueueIsBoundedAndNeverBlocks` |
| Sessions rotate across primaries | `TestRoundRobinAcrossPrimaries` |
| A dead primary costs one dial timeout, not a dropped client | `TestFailsOverToNextPrimary` |
| With no primary reachable, the client is closed instead of left hanging | `TestClosesClientWhenNoPrimaryIsReachable` |
| Either side disconnecting tears down the whole session, with no goroutine leaks | `TestClientDisconnectReleasesEverything`, `TestPrimaryDisconnectClosesClient` |
| Silent clients are closed after `idle_timeout` | `TestIdleTimeoutClosesSilentClients` |
| Shutdown stops accepting and closes every session | `TestShutdownClosesActiveSessions` |

## How it works

Each client connection becomes a session:

```
              ┌───────────── upstream loop ─────────────┐
client ─read─▶│ 1. write chunk to primary (synchronous) │──▶ primary
              │ 2. copy it once, enqueue for shadows    │
              └──────┬──────────────────────┬───────────┘
                     ▼ never blocks         ▼
              shadow queue 1          shadow queue 2      (byte-capped, lazy)
                     │ writev                │ writev
                     ▼                       ▼
                 shadow 1                shadow 2         (replies discarded)

client ◀─write── downstream loop ◀─read── primary
```

- **The primary write is synchronous.** A slow primary slows the client through normal
  TCP backpressure, and the read buffer is never reused while a write from it is still
  pending.
- **Shadows get one shared copy, after the primary accepted the chunk.** So they see
  exactly what production saw. Enqueueing takes an uncontended mutex and never waits:
  if a shadow's queue is full, *that shadow* loses the chunk, and the drop is counted in
  metrics.
- **Shadow writes are batched.** Each shadow writer drains its whole queue with one
  `writev` (`net.Buffers`), under a write deadline.
- **Shadows see the start of the stream.** Chunks that arrive while a shadow is still
  dialing are queued, so it still receives the first frames, usually the device's login.
- **A failed shadow stays down for the rest of that session.** Device protocols are
  stateful (login, handshake, sequence numbers), so redialing mid-stream would feed the
  shadow frames it can't interpret. It rejoins on the client's next connection. The first
  failure of a shadow is logged as a warning and repeats at debug level, so a dead
  staging server can't flood the logs.
- **Idle sessions are cheap.** A session holds two 16 KiB read buffers. Shadow queues
  hold nothing until there's traffic.

## Quick start

```bash
make demo   # toy primary on :9001 and toy shadow on :9002, both log what they receive
make run    # proxy on :9000 with examples/config.json, metrics on :9100

nc localhost 9000
hello            # you get "PRIMARY ACK hello" only; the demo log shows the shadow got it too

curl -s localhost:9100/metrics | grep -v '^#'
```

With Docker (a distroless image running as non-root):

```bash
make docker
docker run --rm -p 4500:4500 -p 9100:9100 \
  -v "$PWD/config.json:/etc/shadowproxy/config.json:ro" shadowproxy:<version>
```

## Configuration

```json
{
  "metrics_addr": ":9100",
  "listeners": [
    {
      "name": "gt06",
      "listen": ":4500",
      "primaries": ["10.0.0.10:3670", "10.0.0.11:3670"],
      "shadows": ["10.0.1.10:3670"],
      "dial_timeout": "3s",
      "idle_timeout": "10m",
      "shadow_write_timeout": "5s",
      "shadow_buffer_bytes": 262144
    }
  ]
}
```

| Field | Default | Meaning |
|---|---|---|
| `metrics_addr` | off | Serves `/metrics` (Prometheus) and `/healthz`. |
| `name` | the listen address | Label used in logs and metrics. |
| `listen` | required | Address clients connect to. |
| `primaries` | required | Upstreams that serve the client. New sessions rotate across them and fail over on dial errors. |
| `shadows` | none | Upstreams that get a copy of the client's bytes. |
| `dial_timeout` | `3s` | Per attempt, for primaries and shadows. |
| `idle_timeout` | off | Closes a session when its client sends nothing for this long. |
| `shadow_write_timeout` | `5s` | Gives up on a shadow that stops reading. |
| `shadow_buffer_bytes` | `262144` | Most bytes queued per shadow per session; beyond it, that shadow drops. |

The config is validated as a whole at start-up. Unknown fields are rejected, so a typo
can't silently drop a setting. Every listening socket is bound before serving starts, so
a port conflict fails the start instead of leaving a half-running proxy.

Flags: `-config`, `-log-level` (`debug|info|warn|error`), `-log-json`,
`-shutdown-timeout`, `-version`. On SIGINT or SIGTERM the proxy stops accepting, closes
sessions and exits; a second signal exits at once.

## Metrics

| Metric | Labels |
|---|---|
| `shadowproxy_connections_total`, `shadowproxy_connections_active` | `listener` |
| `shadowproxy_upstream_bytes_total`, `shadowproxy_downstream_bytes_total` | `listener` |
| `shadowproxy_primary_dial_failures_total`, `shadowproxy_primary_unavailable_total` | `listener` |
| `shadowproxy_shadow_bytes_total`, `shadowproxy_shadow_dropped_bytes_total`, `shadowproxy_shadow_failures_total` | `listener`, `shadow` |
| `shadowproxy_goroutines` | none |

`shadow_dropped_bytes_total / (shadow_bytes_total + shadow_dropped_bytes_total)` tells
you how complete a shadow's view of production is.

## Performance

Run with `make bench`. Measured on an AMD Ryzen 5 8500G (6 cores, 12 threads), Linux,
Go 1.27, over loopback; medians of several runs:

| Benchmark | Result |
|---|---|
| Round trip, 64-byte frame, client → server directly | 8.9 µs |
| Round trip through the proxy, no shadows | 17.5 µs |
| Round trip through the proxy, 2 shadows | 30.4 µs |
| Throughput, one connection, 4 KiB writes, no shadows | ~1.6 GB/s (1.3–2.6 GB/s across runs) |
| Same, 1 shadow | ~1.5 GB/s, 0% dropped |
| Same, 2 shadows | ~1.2 GB/s, 0% dropped |

The proxy adds about one extra loopback hop each way, ~8.6 µs per round trip. Mirroring
to two shadows adds ~13 µs more per frame: each frame wakes two shadow writers that each
make a write, and every server in the benchmark runs on the same machine.

## Testing

```bash
make test    # go test -race ./...
make cover   # 96% of statements
```

The tests run real TCP servers on loopback. They cover the guarantees above, plus a
32-session test that streams random data and checks it byte for byte at both the primary
and the shadow, under the race detector. To check that the tests can actually fail, the
two worst bugs of v1 were put back on purpose: the shared read buffer and blocking shadow
channels. Each one fails the suite. CI runs on the oldest supported Go (1.23) and the
latest.

## Lessons from v1

The first version did its job, but using it at work exposed problems that shaped this
design:

| v1 | Consequence | Now |
|---|---|---|
| One read buffer per connection, reused while earlier chunks still sat in channels | Under load, bytes going to the device or to staging could be overwritten | Synchronous primary write; shadows get their own copy |
| Staging fed through blocking channels | A dead or slow staging server stalled that device's production traffic once the channel filled | A non-blocking, byte-capped queue per shadow; drops are counted |
| A failed production dial left the device connected with nothing behind it | The device hung until it timed out, and goroutines leaked | Fail over to the next primary, else close the client |
| Several 1024-slot channels allocated up front for every connection | Every idle connection paid for them | Queues allocate only when there's traffic |
| Print statements, no metrics, no tests | No visibility in production | Prometheus metrics, structured logs, a test per guarantee |

## Limitations

- **Plaintext protocols only.** The client negotiates TLS keys with the primary, so a
  shadow would only receive ciphertext it can't decrypt. Shadowing TLS traffic would mean
  terminating TLS at the proxy.
- **No half-close.** When either side closes, the whole session ends. That fits device
  protocols, but not request/response protocols that half-close and then wait for a
  reply.
- **Config changes need a restart.** Sessions are long-lived, so a restart drops them and
  devices reconnect.

## Layout

```
cmd/shadowproxy/      entry point: flags, logging, metrics server, signal handling
internal/config/      JSON config: parsing, defaults, validation
internal/proxy/       listener, session relay, shadow writer, tests, benchmarks
internal/metrics/     counters and the Prometheus text format, no dependencies
examples/             demo upstreams and an example config
```

## License

[MIT](LICENSE)
