package main

import (
	"context"
	"net"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
	"github.com/metacubex/sing/common/buf"
)

// Per-outbound counters. Mihomo's rules pick an outbound by name from the tunnel's
// proxy map on every new connection, so counting at that map entry gives the traffic
// each rule sends to that outbound. A proxy group is counted as one outbound, so
// traffic is not counted twice when a group forwards to one of its members.
//
// Only the methods of Mihomo's connection interfaces are exposed. The wrappers do not
// implement sing's upstream-unwrapping methods, so copies cannot skip the counter.

// wrapOutbounds replaces every outbound in the tunnel map with a counting wrapper.
// Call it after the configuration is applied and before any traffic is served.
func wrapOutbounds(reg *registry) {
	proxies := tunnel.Proxies()
	wrapped := make(map[string]C.Proxy, len(proxies))
	for name, p := range proxies {
		wrapped[name] = countingProxy{Proxy: p, c: reg.outbound(name)}
	}
	tunnel.UpdateProxies(wrapped, tunnel.Providers())
}

type countingProxy struct {
	C.Proxy
	c *counter
}

func (p countingProxy) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	conn, err := p.Proxy.DialContext(ctx, m)
	if err != nil {
		return nil, err
	}
	return &countingConn{Conn: conn, c: p.c}, nil
}

func (p countingProxy) ListenPacketContext(ctx context.Context, m *C.Metadata) (C.PacketConn, error) {
	pc, err := p.Proxy.ListenPacketContext(ctx, m)
	if err != nil {
		return nil, err
	}
	return &countingPacketConn{PacketConn: pc, c: p.c}, nil
}

type countingConn struct {
	C.Conn
	c *counter
}

func (k *countingConn) Read(b []byte) (int, error) {
	n, err := k.Conn.Read(b)
	k.c.downlink.Add(int64(n))
	return n, err
}

func (k *countingConn) Write(b []byte) (int, error) {
	n, err := k.Conn.Write(b)
	k.c.uplink.Add(int64(n))
	return n, err
}

func (k *countingConn) ReadBuffer(b *buf.Buffer) error {
	before := b.Len()
	err := k.Conn.ReadBuffer(b)
	k.c.downlink.Add(int64(b.Len() - before))
	return err
}

func (k *countingConn) WriteBuffer(b *buf.Buffer) error {
	n := b.Len()
	err := k.Conn.WriteBuffer(b)
	k.c.uplink.Add(int64(n))
	return err
}

type countingPacketConn struct {
	C.PacketConn
	c *counter
}

func (p *countingPacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, addr, err := p.PacketConn.ReadFrom(b)
	p.c.downlink.Add(int64(n))
	return n, addr, err
}

func (p *countingPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	n, err := p.PacketConn.WriteTo(b, addr)
	p.c.uplink.Add(int64(n))
	return n, err
}

func (p *countingPacketConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	data, put, addr, err := p.PacketConn.WaitReadFrom()
	p.c.downlink.Add(int64(len(data)))
	return data, put, addr, err
}
