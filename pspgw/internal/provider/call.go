package provider

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
)

// maxAnswerBytes is far more than a provider's answer needs.
const maxAnswerBytes = 1 << 20

// Call describes one HTTP request to a provider.
type Call struct {
	Method string
	URL    string
	Header http.Header
	// Body is nil for a request without one.
	Body []byte
}

// Do sends a call and returns the status and the body of the answer.
//
// It decides the question the whole gateway turns on: did the provider
// get the request?
//
//   - No connection was obtained (refused, no route, no name, or the time
//     ran out while connecting): nothing was sent. ErrNotTaken.
//   - Anything else that is not a complete answer (the time ran out after
//     the request went out, the connection broke, the body was cut off):
//     ErrUnknown.
//
// Every other answer is returned for the provider's package to read. What
// it cannot read is unknown as well. That includes a 503: only the
// provider's package can tell the provider's own "I took nothing" from a
// 503 that a proxy on the way made up after it had passed the request on.
// See NotTaken.
func Do(ctx context.Context, client *http.Client, call Call) (int, []byte, error) {
	// Set once a connection is in hand. From then on the request may be
	// on the wire.
	var connected atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	})

	var body io.Reader
	if call.Body != nil {
		body = bytes.NewReader(call.Body)
	}
	req, err := http.NewRequestWithContext(ctx, call.Method, call.URL, body)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: build request: %w", ErrNotTaken, err)
	}
	for name, values := range call.Header {
		req.Header[name] = values
	}

	resp, err := client.Do(req)
	if err != nil {
		if !connected.Load() {
			return 0, nil, fmt.Errorf("%w: %w", ErrNotTaken, err)
		}
		return 0, nil, fmt.Errorf("%w: %w", ErrUnknown, err)
	}
	defer func() { _ = resp.Body.Close() }()

	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes+1))
	if err != nil {
		return 0, nil, fmt.Errorf("%w: read answer: %w", ErrUnknown, err)
	}
	if len(answer) > maxAnswerBytes {
		return 0, nil, fmt.Errorf("%w: the answer is longer than %d bytes", ErrUnknown, maxAnswerBytes)
	}
	return resp.StatusCode, answer, nil
}

// Unreadable wraps an answer that arrived but makes no sense. The provider
// got the request, so the outcome is unknown.
func Unreadable(status int, reason string) error {
	return fmt.Errorf("%w: answer with status %d: %s", ErrUnknown, status, reason)
}

// NotTaken wraps a 503 that carries the provider's own error body, which
// by the provider's contract means it processed nothing. A 503 without
// that body goes to Unreadable.
func NotTaken(status int) error {
	return fmt.Errorf("%w: it answered %d with its own \"unavailable\"", ErrNotTaken, status)
}

// IsNotTaken reports whether err says the provider did not take the request.
func IsNotTaken(err error) bool { return errors.Is(err, ErrNotTaken) }

// NewHTTPClient returns the client for calls to providers. A call is
// bounded by its context, so the client has no timeout of its own.
func NewHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The gateway talks to the provider it was configured with, directly.
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = 16
	return &http.Client{
		Transport: transport,
		// A redirect is not an answer the gateway understands. Following
		// one would send the request, and with it the instrument token,
		// to a host that nobody configured.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}
