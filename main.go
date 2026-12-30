// Command mcore runs Mihomo as a proxy core for Remnawave Node.
//
// It imports unmodified Mihomo as a library. Outbounds, rules and DNS are run by
// Mihomo from a native YAML file. VLESS listeners with a ws-path or xhttp-config
// are taken out of that file and served here, so that users can be counted and
// disconnected without rebuilding the listener.
//
// The management API has no authentication yet: bind it to loopback only.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/metacubex/mihomo/adapter/inbound"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/hub/executor"
	"github.com/metacubex/mihomo/listener/sing"
	"github.com/metacubex/mihomo/listener/sing_vless"
	mihomoVMess "github.com/metacubex/mihomo/transport/vmess"
	"github.com/metacubex/mihomo/transport/xhttp"
	"github.com/metacubex/mihomo/tunnel"

	"github.com/metacubex/http"
	"github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/yamux"
	"gopkg.in/yaml.v3"
)

type user struct {
	Username string `yaml:"username" json:"name"`
	UUID     string `yaml:"uuid" json:"uuid"`
}

type listenerSpec struct {
	YamuxIdleTimeout time.Duration `yaml:"-"`
	Name             string        `yaml:"name"`
	Type             string        `yaml:"type"`
	Listen           string        `yaml:"listen"`
	Port             string        `yaml:"port"`
	WsPath           string        `yaml:"ws-path"`
	XHTTP            struct {
		Path string `yaml:"path"`
		Host string `yaml:"host"`
		Mode string `yaml:"mode"`

		XPaddingBytes        string `yaml:"x-padding-bytes"`
		ScStreamUpServerSecs string `yaml:"sc-stream-up-server-secs"`
		ScMaxEachPostBytes   string `yaml:"sc-max-each-post-bytes"`
	} `yaml:"xhttp-config"`
	Users []user `yaml:"users"`
}

// realIP trusts CF-Connecting-IP only when the peer is loopback or private,
// which is the case behind cloudflared.
func realIP(r *http.Request) {
	host, port, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return
	}
	peer := net.ParseIP(host)
	if peer == nil || !(peer.IsLoopback() || peer.IsPrivate()) {
		return
	}
	if ip := net.ParseIP(r.Header.Get("Cf-Connecting-Ip")); ip != nil {
		r.RemoteAddr = net.JoinHostPort(ip.String(), port)
	}
}

type clientConn struct {
	net.Conn
	remote net.Addr
}

func (c clientConn) RemoteAddr() net.Addr { return c.remote }

func serve(reg *registry, spec listenerSpec, tun C.Tunnel) error {
	in := reg.inbound(spec.Name)
	in.idle = yamux.NewIdlePolicy(spec.YamuxIdleTimeout)
	handler, err := sing.NewListenerHandler(sing.ListenerConfig{
		Tunnel:    tun,
		Type:      C.VLESS,
		Additions: []inbound.Addition{inbound.WithInName(spec.Name), inbound.WithSpecialRules("")},
	})
	if err != nil {
		return err
	}
	in.newService = func(names, uuids []string) *sing_vless.Service[string] {
		s := sing_vless.NewService[string](handler)
		s.UpdateUsers(names, uuids, make([]string, len(names)))
		return s
	}
	for _, u := range spec.Users {
		in.users[uuidKey(u.UUID)] = u
	}
	in.rebuild()

	handle := func(raw net.Conn) {
		// The VLESS request starts with version (1 byte) and UUID (16 bytes).
		head := make([]byte, 17)
		if err := readFull(raw, head); err != nil {
			_ = raw.Close()
			return
		}
		var id [16]byte
		copy(id[:], head[1:])
		conn, service, done, ok := reg.open(in, id, raw)
		if !ok {
			_ = raw.Close()
			return
		}
		defer done()
		conn.up(len(head))
		err := service.NewConnection(context.Background(), N.NewCachedConn(conn, head), metadata.Metadata{
			Protocol: "vless",
			Source:   metadata.SocksaddrFromNet(raw.RemoteAddr()),
		})
		if err != nil {
			_ = conn.Close()
		}
	}

	server := &http.Server{Protocols: new(http.Protocols)}
	server.Protocols.SetHTTP1(true)
	var next http.Handler
	if spec.WsPath != "" {
		mux := http.NewServeMux()
		mux.HandleFunc(spec.WsPath, func(w http.ResponseWriter, r *http.Request) {
			conn, err := mihomoVMess.StreamUpgradedWebsocketConn(w, r)
			if err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			// The upgrade hands back the raw socket, which knows only the
			// peer (cloudflared), not the client named in the request.
			if addr, err := net.ResolveTCPAddr("tcp", r.RemoteAddr); err == nil {
				conn = clientConn{conn, addr}
			}
			handle(conn)
		})
		next = mux
	} else {
		next, err = xhttp.NewServerHandler(xhttp.ServerOption{
			Config: xhttp.Config{
				Path: spec.XHTTP.Path, Host: spec.XHTTP.Host, Mode: spec.XHTTP.Mode,
				XPaddingBytes:        spec.XHTTP.XPaddingBytes,
				ScStreamUpServerSecs: spec.XHTTP.ScStreamUpServerSecs,
				ScMaxEachPostBytes:   spec.XHTTP.ScMaxEachPostBytes,
			},
			ConnHandler: handle,
		})
		if err != nil {
			return err
		}
		server.Protocols.SetUnencryptedHTTP2(true)
	}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		realIP(r)
		next.ServeHTTP(w, r)
	})
	ln, err := net.Listen("tcp", net.JoinHostPort(spec.Listen, spec.Port))
	if err != nil {
		return err
	}
	go func() { log.Fatal(server.Serve(ln)) }()
	log.Printf("managed listener %s on %s", spec.Name, ln.Addr())
	return nil
}

// The node forwards native Mihomo options but generates the listeners itself.
// Consume this extension before passing the remaining options to Mihomo.
func applyIdleTimeouts(doc map[string]any, managed []listenerSpec) error {
	const key = "yamux-idle-timeouts"
	raw, ok := doc[key]
	if !ok {
		return nil
	}
	values, ok := raw.(map[string]any)
	if !ok {
		return fmt.Errorf("%s must map listener names to durations", key)
	}
	targets := make(map[string]*listenerSpec)
	for i := range managed {
		targets[managed[i].Name] = &managed[i]
	}
	for tag, v := range values {
		spec := targets[tag]
		if spec == nil {
			return fmt.Errorf("%s: unknown managed listener %q", key, tag)
		}
		text, ok := v.(string)
		timeout, err := time.ParseDuration(text)
		if !ok || err != nil || timeout < 0 || (timeout > 0 && timeout < time.Second) {
			return fmt.Errorf("%s.%s must be a duration of at least 1s or 0s", key, tag)
		}
		spec.YamuxIdleTimeout = timeout
	}
	delete(doc, key)
	return nil
}

func main() {
	configPath := flag.String("f", "config.yaml", "native Mihomo YAML")
	api := flag.String("api", "127.0.0.1:19090", "management API (loopback only)")
	showVersion := flag.Bool("version", false, "print the Mihomo version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(C.Version)
		return
	}

	raw, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		log.Fatal(err)
	}
	var managed []listenerSpec
	var rest []any
	listeners, _ := doc["listeners"].([]any)
	for _, item := range listeners {
		data, _ := yaml.Marshal(item)
		var spec listenerSpec
		if err := yaml.Unmarshal(data, &spec); err != nil {
			log.Fatal(err)
		}
		if spec.Type == "vless" && (spec.WsPath != "" || spec.XHTTP.Path != "") {
			managed = append(managed, spec)
		} else {
			rest = append(rest, item)
		}
	}
	if err := applyIdleTimeouts(doc, managed); err != nil {
		log.Fatal(err)
	}
	doc["listeners"] = rest
	stripped, err := yaml.Marshal(doc)
	if err != nil {
		log.Fatal(err)
	}

	abs, _ := filepath.Abs(*configPath)
	C.SetHomeDir(filepath.Dir(abs))
	cfg, err := executor.ParseWithBytes(stripped)
	if err != nil {
		log.Fatal(err)
	}
	executor.ApplyConfig(cfg, true)

	reg := newRegistry()
	wrapOutbounds(reg)
	for _, spec := range managed {
		if err := serve(reg, spec, tunnel.Tunnel); err != nil {
			log.Fatal(err)
		}
	}
	apiListener, err := net.Listen("tcp", *api)
	if err != nil {
		log.Fatal(err)
	}
	go func() { log.Fatal(http.Serve(apiListener, reg.api())) }()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	// Hand the undrained counters to whoever supervises the process.
	_ = json.NewEncoder(os.Stdout).Encode(reg.drain(true))
}
