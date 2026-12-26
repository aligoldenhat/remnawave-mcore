# remnawave-mcore

Mihomo proxy core for Remnawave Node. Built on unmodified Mihomo (as a Go library)
and GPL-3.0, like Mihomo itself.

- Runs outbounds, rules and DNS from a native Mihomo YAML document.
- Serves the VLESS listeners that carry users (`ws-path` or `xhttp-config`) itself,
  so users can be counted and disconnected per user, including inside sing-mux.

Status: early. The management API has **no authentication yet** and must stay on
loopback. Build with `./build.sh` (Docker, no local Go needed).

Flags: `-f` config file, `-api` management address (default 127.0.0.1:19090), `-version`.
