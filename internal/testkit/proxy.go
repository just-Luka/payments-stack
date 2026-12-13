package testkit

import (
	"errors"
	"io"
	"net"
	"sync"
)

// tcpProxy passes TCP connections on to a target and can be told to drop
// them all. It stands between a test and a container, for two reasons.
// Its port is known before the container starts, which a broker needs to
// tell its clients where to connect. And cutting it looks to a client
// like a dependency that went away, without stopping the container.
type tcpProxy struct {
	listener net.Listener

	mu     sync.Mutex
	target string
	cut    bool
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

// newTCPProxy listens on a free port of the loopback address. Until a
// target is set, every connection is closed at once.
func newTCPProxy() (*tcpProxy, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &tcpProxy{listener: listener, conns: make(map[net.Conn]struct{})}
	p.wg.Add(1)
	go p.accept()
	return p, nil
}

// Addr is the address clients connect to.
func (p *tcpProxy) Addr() string { return p.listener.Addr().String() }

// SetTarget sets where connections are passed on to.
func (p *tcpProxy) SetTarget(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target = addr
}

// SetCut drops every open connection and every new one while cut is true.
func (p *tcpProxy) SetCut(cut bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = cut
	if cut {
		for conn := range p.conns {
			_ = conn.Close()
		}
	}
}

// Close stops the proxy and waits for its goroutines.
func (p *tcpProxy) Close() {
	_ = p.listener.Close()
	p.SetCut(true)
	p.wg.Wait()
}

func (p *tcpProxy) accept() {
	defer p.wg.Done()
	for {
		client, err := p.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		p.wg.Add(1)
		go p.serve(client)
	}
}

func (p *tcpProxy) serve(client net.Conn) {
	defer p.wg.Done()
	defer func() { _ = client.Close() }()

	p.mu.Lock()
	target, cut := p.target, p.cut
	p.mu.Unlock()
	if cut || target == "" {
		return
	}
	upstream, err := net.Dial("tcp", target)
	if err != nil {
		return
	}
	defer func() { _ = upstream.Close() }()

	// Register both ends, unless the proxy was cut while dialling.
	p.mu.Lock()
	if p.cut {
		p.mu.Unlock()
		return
	}
	p.conns[client], p.conns[upstream] = struct{}{}, struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.conns, client)
		delete(p.conns, upstream)
		p.mu.Unlock()
	}()

	// When one direction ends, both connections are closed, which ends
	// the other direction.
	done := make(chan struct{}, 2)
	pipe := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src)
		done <- struct{}{}
	}
	go pipe(upstream, client)
	go pipe(client, upstream)
	<-done
	_ = client.Close()
	_ = upstream.Close()
	<-done
}
