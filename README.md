# remnawave-mcore

Mihomo proxy core for Remnawave Node. Built on unmodified Mihomo (as a Go library)
and GPL-3.0, like Mihomo itself.

- Runs outbounds, rules and DNS from a native Mihomo YAML document.
- Serves the VLESS listeners that carry users (`ws-path` or `xhttp-config`) itself,
  so users can be counted and disconnected per user, including inside sing-mux.

Status: early. The management API has **no authentication yet** and must stay on
loopback. Build with `./build.sh` (Docker, no local Go needed).

Flags: `-f` config file, `-api` management address (default 127.0.0.1:19090), `-version`.

## Server-side Yamux observation and cleanup

This build tracks Yamux sessions on managed VLESS listeners. By default
it never closes a session for idleness. No subscription changes are needed.
The node's native profile renderer passes through the following optional
field inside the panel's existing `mihomo` block. In a standalone mcore
document it belongs at the top level.

```yaml
yamux-idle-timeouts:
  argo-ws-ger: 20s
```

This example enables cleanup only on the named listener. Set it to
`0s` or remove the field for observation only. Unknown tags, negative
durations and positive values below one second fail validation. Use
duration strings with units. Treat reloading the config as disruptive.

Inspect metrics only through the loopback management interface. It has
no authentication. The endpoint reports JSON by inbound name.

```sh
curl -fsS http://127.0.0.1:19090/yamux
```

- `sessions`, `activeSessions`, `emptySessions` and `streams` are current
  Yamux counts. They exclude plain WS and other mux protocols.
- `emptyAtLeastSeconds` gives cumulative counts of currently empty
  sessions at 15, 30, 45, 60 and 120 seconds. Do not sum these buckets.
- `timeoutSeconds` is the configured timeout. `idleClosesTotal` is
  cumulative since startup. Snapshots can differ slightly across
  concurrent opens and closes.

The go.mod replacement pins [aligoldenhat/yamux](https://github.com/aligoldenhat/yamux/commit/bf3dcec525a7c201477237140cd1749d7edb6a41)
based on MetaCubeX/yamux dd5f17c0be49. The fork retains the original
module path so sing-mux and mcore share the same session types. The authenticated connection exposes
a per-listener policy through the existing sing wrapper chain. Clients
and unrelated listeners without that policy do not register timers.

The empty timer starts at session creation and when the last stream
leaves the stream map. Protocol keepalives do not reset it. An open
stream with zero traffic still blocks expiry. Expiry and stream admission
use the same lock. Stale callbacks cannot retire a reused session. The
timer marks it retiring before dropping the lock and closing the socket.
A client opening a stream in flight at that instant may need to retry.
This is not HTTP/2 graceful shutdown. Avoid enabling cleanup on all
listeners until reconnects work under realistic latency and load.

### Validation

Use Go 1.26 and the existing build process. The loopback test needs Python
3 and an unmodified mihomo executable on PATH. It creates temporary users,
a local HTTP probe, and TCP echo sockets. No public endpoints are used.

```sh
go test ./...
go vet ./...
go test github.com/metacubex/yamux
go test -race -run '^TestIdle' github.com/metacubex/yamux
mkdir -p bin
CGO_ENABLED=0 go build -trimpath -o bin/mcore .
python3 tests/yamux_idle.py bin/mcore --timeout 0
python3 tests/yamux_idle.py bin/mcore --timeout 20
```

Start a separate canary with the timeout omitted. Compare active streams,
empty-session durations and tunnel occupancy over multiple probe cycles.
Only then test a timeout on one listener. Track cold connection failures,
long-lived playback and CPU. Revert to observation if retries increase.
The node Dockerfile normally fetches upstream main. Use its mcore-build
named context with the locally built mcore binary to test this branch.
