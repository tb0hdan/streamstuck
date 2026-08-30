package monitor

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/tb0hdan/streamstuck/internal/config"
)

// icyPrefix is the status line legacy Shoutcast servers send instead of an
// HTTP one.
const icyPrefix = "ICY "

// icyConn rewrites a Shoutcast "ICY 200 OK" status line into "HTTP/1.0 200 OK"
// on the way in.
//
// Go's HTTP client rejects the real thing outright with `malformed HTTP
// version "ICY"`, which would make a large slice of the internet radio estate
// permanently unmonitorable. The rewrite happens once, on the first read after
// the request has been written, and every other byte passes through untouched.
type icyConn struct {
	net.Conn
	once sync.Once
	r    io.Reader
}

func newICYConn(c net.Conn) net.Conn { return &icyConn{Conn: c} }

func (c *icyConn) Read(p []byte) (int, error) {
	c.once.Do(c.sniff)
	return c.r.Read(p)
}

func (c *icyConn) sniff() {
	br := bufio.NewReader(c.Conn)
	c.r = br

	// Peek blocks until the bytes arrive or the read deadline fires; by
	// this point the request is already on the wire.
	prefix, err := br.Peek(len(icyPrefix))
	if err != nil || string(prefix) != icyPrefix {
		// Either a normal HTTP response or a failure the client should
		// surface itself. Leave the stream alone.
		return
	}
	_, _ = br.Discard(len(icyPrefix))
	c.r = io.MultiReader(strings.NewReader("HTTP/1.0 "), br)
}

// newClient builds the HTTP client used for every stream.
//
// Connection pooling is disabled on purpose: sessions are long-lived and never
// reused, so a pool would only hold dead sockets. There is no client-level
// timeout either, because the response body is meant to run forever; the idle
// watchdog in the read loop is what bounds it.
func newClient(cfg config.Monitor) *http.Client {
	dialer := &net.Dialer{
		Timeout:   cfg.ConnectTimeout.D(),
		KeepAlive: 30 * time.Second,
	}
	tlsDialer := &tls.Dialer{NetDialer: dialer}

	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return newICYConn(c), nil
		},
		DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := tlsDialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return newICYConn(c), nil
		},
		// The ICY rewrite only makes sense over HTTP/1.x, and no radio
		// origin needs h2.
		ForceAttemptHTTP2: false,
		DisableKeepAlives: true,
		// Audio is already compressed, and a transparently gunzipped
		// body would hide the true wire byte rate from the stall
		// detector.
		DisableCompression:    true,
		ResponseHeaderTimeout: cfg.ResponseHeaderTimeout.D(),
	}

	return &http.Client{
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > cfg.MaxRedirects {
				return errTooManyRedirects
			}
			return nil
		},
	}
}
