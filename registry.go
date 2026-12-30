package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/listener/sing_vless"

	"github.com/metacubex/http"
	"github.com/metacubex/yamux"
)

// counter outlives the sessions that feed it, so closing a connection never
// loses bytes. uplink is client to server.
type counter struct{ uplink, downlink atomic.Int64 }

func (s *session) YamuxIdlePolicy() *yamux.IdlePolicy { return s.idle }

type session struct {
	idle     *yamux.IdlePolicy
	net.Conn // only net.Conn: nothing may unwrap past the counter
	user     string
	c        *counter
	inbound  string
	born     time.Time
}

func (s *session) up(n int) { s.c.uplink.Add(int64(n)) }

func (s *session) Read(b []byte) (int, error) {
	n, err := s.Conn.Read(b)
	s.c.uplink.Add(int64(n))
	return n, err
}

func (s *session) Write(b []byte) (int, error) {
	n, err := s.Conn.Write(b)
	s.c.downlink.Add(int64(n))
	return n, err
}

type vlessInbound struct {
	idle       *yamux.IdlePolicy
	name       string
	users      map[[16]byte]user
	newService func(names, uuids []string) *sing_vless.Service[string]
	// Replaced as a whole on every change, never mutated.
	service *sing_vless.Service[string]
}

func (in *vlessInbound) rebuild() {
	var names, uuids []string
	for _, u := range in.users {
		names = append(names, u.Username)
		uuids = append(uuids, u.UUID)
	}
	in.service = in.newService(names, uuids)
}

type registry struct {
	mu        sync.Mutex
	inbounds  map[string]*vlessInbound
	counters  map[string]*counter
	outbounds map[string]*counter
	sessions  map[string]map[*session]struct{}
}

func newRegistry() *registry {
	return &registry{
		inbounds:  map[string]*vlessInbound{},
		counters:  map[string]*counter{},
		outbounds: map[string]*counter{},
		sessions:  map[string]map[*session]struct{}{},
	}
}

func uuidKey(s string) [16]byte { return utils.UUIDMap(s) }

func (r *registry) inbound(name string) *vlessInbound {
	in := &vlessInbound{name: name, users: map[[16]byte]user{}}
	r.inbounds[name] = in
	return in
}

// open authenticates and registers a session under one lock, so a revocation
// can not fall between the two.
func (r *registry) open(in *vlessInbound, id [16]byte, raw net.Conn) (*session, *sing_vless.Service[string], func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	u, ok := in.users[id]
	if !ok {
		return nil, nil, nil, false
	}
	c := r.counters[u.Username]
	if c == nil {
		c = &counter{}
		r.counters[u.Username] = c
	}
	s := &session{idle: in.idle, Conn: raw, user: u.Username, c: c, inbound: in.name, born: time.Now()}
	if r.sessions[u.Username] == nil {
		r.sessions[u.Username] = map[*session]struct{}{}
	}
	r.sessions[u.Username][s] = struct{}{}
	return s, in.service, func() {
		r.mu.Lock()
		delete(r.sessions[u.Username], s)
		r.mu.Unlock()
	}, true
}

func (r *registry) add(inboundName string, u user) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	in := r.inbounds[inboundName]
	if in == nil {
		return false
	}
	for id, old := range in.users {
		if old.Username == u.Username {
			delete(in.users, id)
		}
	}
	in.users[uuidKey(u.UUID)] = u
	in.rebuild()
	return true
}

// remove revokes a user everywhere and closes their transport connections,
// which also ends every multiplexed stream inside them.
func (r *registry) remove(name string) int {
	r.mu.Lock()
	for _, in := range r.inbounds {
		changed := false
		for id, u := range in.users {
			if u.Username == name {
				delete(in.users, id)
				changed = true
			}
		}
		if changed {
			in.rebuild()
		}
	}
	var victims []*session
	for s := range r.sessions[name] {
		victims = append(victims, s)
	}
	r.mu.Unlock()
	for _, s := range victims {
		_ = s.Close()
	}
	return len(victims)
}

type traffic struct {
	Uplink   int64 `json:"uplink"`
	Downlink int64 `json:"downlink"`
}

// outbound returns the counter for an outbound, creating it on first use.
func (r *registry) outbound(name string) *counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.outbounds[name]
	if c == nil {
		c = &counter{}
		r.outbounds[name] = c
	}
	return c
}

func (r *registry) drainOutbounds(reset bool) map[string]traffic {
	r.mu.Lock()
	defer r.mu.Unlock()
	return snapshot(r.outbounds, reset)
}

func (r *registry) drain(reset bool) map[string]traffic {
	r.mu.Lock()
	defer r.mu.Unlock()
	return snapshot(r.counters, reset)
}

func snapshot(counters map[string]*counter, reset bool) map[string]traffic {
	out := map[string]traffic{}
	for name, c := range counters {
		var t traffic
		if reset {
			t = traffic{c.uplink.Swap(0), c.downlink.Swap(0)}
		} else {
			t = traffic{c.uplink.Load(), c.downlink.Load()}
		}
		if t.Uplink != 0 || t.Downlink != 0 {
			out[name] = t
		}
	}
	return out
}

func (r *registry) online() map[string][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string][]string{}
	for name, set := range r.sessions {
		for s := range set {
			host, _, _ := net.SplitHostPort(s.RemoteAddr().String())
			out[name] = append(out[name], host)
		}
	}
	return out
}

func (r *registry) api() http.Handler {
	mux := http.NewServeMux()
	reply := func(w http.ResponseWriter, v any) { _ = json.NewEncoder(w).Encode(v) }
	mux.HandleFunc("/add", func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		reply(w, r.add(q.Get("inbound"), user{Username: q.Get("name"), UUID: q.Get("uuid")}))
	})
	mux.HandleFunc("/remove", func(w http.ResponseWriter, req *http.Request) {
		reply(w, r.remove(req.URL.Query().Get("name")))
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, req *http.Request) {
		reply(w, r.drain(req.URL.Query().Get("reset") == "true"))
	})
	mux.HandleFunc("/outbounds", func(w http.ResponseWriter, req *http.Request) {
		reply(w, r.drainOutbounds(req.URL.Query().Get("reset") == "true"))
	})
	mux.HandleFunc("/online", func(w http.ResponseWriter, req *http.Request) { reply(w, r.online()) })
	mux.HandleFunc("/sessions", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		out := []string{}
		for name, set := range r.sessions {
			for s := range set {
				out = append(out, fmt.Sprintf("%s %s %s age=%s up=%d down=%d", s.inbound, name, s.RemoteAddr(), time.Since(s.born).Round(time.Second), s.c.uplink.Load(), s.c.downlink.Load()))
			}
		}
		sort.Strings(out)
		reply(w, out)
	})
	mux.HandleFunc("/yamux", func(w http.ResponseWriter, req *http.Request) {
		out := make(map[string]yamux.IdleStats)
		for name, in := range r.inbounds {
			if in.idle != nil {
				out[name] = in.idle.Stats()
			}
		}
		reply(w, out)
	})
	mux.HandleFunc("/mem", func(w http.ResponseWriter, req *http.Request) {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		reply(w, map[string]any{"heapAlloc": m.HeapAlloc, "sys": m.Sys, "numGC": m.NumGC,
			"gcCPUFraction": m.GCCPUFraction, "goroutines": runtime.NumGoroutine()})
	})
	return mux
}

func readFull(c net.Conn, b []byte) error {
	_, err := io.ReadFull(c, b)
	return err
}
