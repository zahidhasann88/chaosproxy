# chaosproxy

A small TCP proxy that sits between two services and injects network failures,
so you can test how your app copes. Written in Go using only the standard library.

## Problem

Code that talks over a network is usually tested on a network that works. The
bugs appear when a peer goes silent, resets the connection halfway through a
response, or slows to a trickle. Those failures are hard to cause on demand, and
harder to cause the same way twice.

chaosproxy causes them on purpose, and repeatably. Point your app at the proxy
instead of the real service.

| Fault `type` | Effect | Parameters |
|---|---|---|
| `latency` | Delays data, keeping its order | `latency_ms`, `jitter_ms` (±) |
| `bandwidth` | Limits the transfer rate | `bytes_per_second` |
| `reset` | Sends a real TCP RST | `after_bytes` (default 0: at once) |
| `close` | Closes normally after exactly N bytes | `after_bytes` |
| `blackhole` | Accepts data and never responds | none |
| `corrupt` | Changes random bytes | `corrupt_rate` (fraction of bytes) |

Every fault has a `name`, a `direction` (`upstream` is client to server,
`downstream` is server to client, or `both`) and a `probability` (default 1).

## Demo

`http.Get` in Go has no timeout. `go run ./demo` shows what that means when a
server goes silent, and how a client with a timeout and retries recovers:

```
1. Healthy network, naive client
  got "price: 42"
2. Blackhole on 50% of connections, naive client (no timeout)
  still waiting after 3s, and nothing will wake it
3. Same fault, fixed client (500ms timeout, 3 tries)
  attempt 1 failed after 500ms: Get "http://127.0.0.1:58021": context deadline exceeded (Client.Timeout exceeded while awaiting headers)
  got "price: 42" after 500ms
The naive client is still hanging.
```

## Usage

Needs Go 1.25 or later.

```sh
go build .
./chaosproxy -config config.example.json -seed 42 -v
```

| Flag | Meaning |
|---|---|
| `-config` | Config file (default `chaosproxy.json`) |
| `-seed` | Makes fault decisions repeatable. If unset, a random seed is chosen and logged |
| `-grace` | How long shutdown waits for open connections (default 5s) |
| `-v` | Logs each connection's number and the faults it got |

See [config.example.json](config.example.json) for the config format. Unknown
or misplaced settings are errors, because a fault that is silently ignored looks
just like an app that copes well.

Faults can be changed while the proxy runs. Changes are not saved to the file.

```sh
curl http://127.0.0.1:8474/routes
curl -X PUT http://127.0.0.1:8474/routes/db/faults/silence -d '{"type":"blackhole","direction":"downstream"}'
curl -X DELETE http://127.0.0.1:8474/routes/db/faults/silence
```

In Windows PowerShell, `curl` is an alias for another command, so run these in Git
Bash or use `Invoke-RestMethod`.

The API has no authentication. It refuses to bind to a non-loopback address, and
checks the `Host` header so that a web page can't reach it by DNS rebinding.

## Design

```
client ──> read ─> corrupt ─> pace ─> delay queue ─> count (close/reset) ─> write ──> upstream
client <── the same, with separate state <─────────────────────────────────────────── upstream
```

- **The two directions are independent.** EOF on one becomes a half-close on the
  other side, and replies keep flowing. An error ends both, and is passed on as
  an RST so that a broken stream never looks complete.
- **Latency is a queue, not a sleep.** Sleeping between read and write would
  delay each chunk after the previous one and turn latency into a bandwidth limit.
- **Buffers are bounded,** so a slow receiver slows the sender through TCP's own
  flow control.
- **Faults are decided once, when a connection is accepted.** Each fault has its
  own random stream, hashed from the seed, route, connection number, fault name
  and direction. Adding a fault doesn't change what the others do.
- **A clean close drains first.** Closing a socket with unread data sends an RST,
  which can destroy data that was already delivered.
- **No goroutine outlives the proxy.** `Shutdown` waits for all of them, and the
  tests check for leaks.

Code: `internal/proxy` (connections), `internal/fault` (decisions and the byte
pipeline), `internal/admin` (API), `internal/config`.

## Benchmarks

Over loopback, on one laptop (Intel i7-8665U, 8 threads, Windows 10). Linux
means the `golang:1.25` Docker image on WSL2 on the same machine. Values are the
median of 10 rounds, with the lowest and highest in brackets. The spread is
wide, so treat these as rough sizes, not precise figures.

- **direct:** no proxy
- **proxy:** a route without faults
- **pipeline:** a route with a fault that never triggers, to show the overhead of
  the fault code itself

**Throughput, one connection, 64 KiB writes (MB/s)**

| | Linux | Windows |
|---|---|---|
| direct | 3222 (2116–5608) | 2270 (921–3053) |
| proxy | 2302 (1277–2449) | 927 (482–1118) |
| pipeline | 1678 (1214–1858) | 818 (383–1106) |

**Round trip, 64 bytes (mean, µs)**

| | Linux | Windows |
|---|---|---|
| direct | 13.2 (11.4–20.0) | 26.4 (21.5–32.0) |
| proxy | 22.2 (20.4–43.9) | 50.1 (41.8–80.2) |
| pipeline | 22.8 (19.1–39.2) | 48.9 (43.0–86.4) |

So the proxy adds about 9 µs per round trip on Linux and 24 µs on Windows. On
Linux the 99th percentile was 38 µs direct, 50 µs for proxy and 60 µs for
pipeline. Windows percentiles are left out because its clock is too coarse.

To run them:

```sh
go test -run '^$' -bench . -benchtime 300ms -count 10 ./internal/proxy
```

The figures above ran the whole set 10 times in turn, rather than each benchmark
10 times in a row as `-count` does, so that drift affected all of them equally.

## Tests

```sh
go test -race ./...
```

Each fault has an integration test that checks what a real client sees. CI runs
them on Linux and Windows, whose TCP stacks differ in how they report resets.
`-race` needs a C compiler on Windows.

## Limitations

- **Runtime changes affect only new connections.** A connection pool keeps its
  old behaviour until it reconnects.
- **Not everything is repeatable.** Which connections are hit and which bytes are
  corrupted depend only on the seed. Jitter is drawn per chunk, and TCP chunking
  varies. Connections are numbered in accept order, so concurrent clients may
  swap numbers.
- **It works on the byte stream, not on packets.** It can't drop, duplicate or
  reorder packets, or make a connect attempt time out.
- **An unreachable upstream looks like a reset after connecting,** not a refused
  connection, because the client is accepted first.
- **After a reset, the client may read fewer than `after_bytes` bytes.** Its OS may
  discard data it has already received.
- **Latency limits throughput** to 4 MiB in flight per direction.
- **A blackhole ends 30 seconds after the client sends a FIN,** because TCP can't
  tell a client that is still waiting from one that has gone. With a
  `downstream` blackhole, a client that keeps sending after the upstream has
  closed may see a reset.
- **If both directions are stalled,** a client's reset goes unnoticed until one
  of them moves again.
- No UDP, TLS termination or web UI.

## Should you use this?

Often an established tool is the better choice:

- **[Toxiproxy](https://github.com/Shopify/toxiproxy)** is the closest match. It is
  mature, has client libraries for many languages, a CLI, metrics and custom
  faults, and can change faults on connections that are already open. It has a seed
  flag too. For a team's test suite, start there.
- **Linux `tc netem`** works on packets, so it can do real loss, duplication and
  reordering, for any protocol. It needs root.

chaosproxy may suit you if you want byte corruption, decisions that stay the same
for each numbered connection as you add or remove other faults, or a codebase
small enough to read in one sitting.
