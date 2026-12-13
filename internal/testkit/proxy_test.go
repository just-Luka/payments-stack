package testkit

import (
	"bufio"
	"fmt"
	"net"
	"testing"
	"time"
)

// echoServer answers every line with the same line.
func echoServer(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				scanner := bufio.NewScanner(conn)
				for scanner.Scan() {
					if _, err := fmt.Fprintln(conn, scanner.Text()); err != nil {
						return
					}
				}
			}()
		}
	}()
	return listener.Addr().String()
}

// echo sends one line and returns the answer.
func echo(conn net.Conn, line string) (string, error) {
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := fmt.Fprintln(conn, line); err != nil {
		return "", err
	}
	answer, err := bufio.NewReader(conn).ReadString('\n')
	return answer, err
}

func TestProxyPassesConnectionsOnAndCanBeCut(t *testing.T) {
	proxy, err := newTCPProxy()
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	// Without a target a connection is closed at once.
	conn, err := net.Dial("tcp", proxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if answer, err := echo(conn, "early"); err == nil {
		t.Errorf("got %q through a proxy without a target", answer)
	}
	_ = conn.Close()

	proxy.SetTarget(echoServer(t))
	first, err := net.Dial("tcp", proxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Close() }()
	if answer, err := echo(first, "one"); err != nil || answer != "one\n" {
		t.Fatalf("echo = %q, %v", answer, err)
	}

	// Cut: the open connection dies, and a new one gets no answer.
	proxy.SetCut(true)
	if answer, err := echo(first, "two"); err == nil {
		t.Errorf("got %q over a cut connection", answer)
	}
	second, err := net.Dial("tcp", proxy.Addr())
	if err == nil {
		if answer, err := echo(second, "three"); err == nil {
			t.Errorf("got %q through a cut proxy", answer)
		}
		_ = second.Close()
	}

	// Restored: new connections work again.
	proxy.SetCut(false)
	third, err := net.Dial("tcp", proxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = third.Close() }()
	if answer, err := echo(third, "four"); err != nil || answer != "four\n" {
		t.Errorf("echo after the cut = %q, %v", answer, err)
	}
}

func TestProxyCloseEndsOpenConnections(t *testing.T) {
	proxy, err := newTCPProxy()
	if err != nil {
		t.Fatal(err)
	}
	proxy.SetTarget(echoServer(t))
	conn, err := net.Dial("tcp", proxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := echo(conn, "one"); err != nil {
		t.Fatal(err)
	}

	closed := make(chan struct{})
	go func() { proxy.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waits for an open connection")
	}
	if _, err := net.DialTimeout("tcp", proxy.Addr(), time.Second); err == nil {
		t.Error("the proxy still accepts connections after Close")
	}
}
