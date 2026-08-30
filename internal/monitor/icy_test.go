package monitor

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/tb0hdan/streamstuck/internal/config"
)

func testMonitorConfig() config.Monitor {
	c := config.Default().Monitor
	c.ConnectTimeout = config.Duration(2 * time.Second)
	c.ResponseHeaderTimeout = config.Duration(2 * time.Second)
	c.IdleTimeout = config.Duration(500 * time.Millisecond)
	c.ReconnectMin = config.Duration(10 * time.Millisecond)
	c.ReconnectMax = config.Duration(50 * time.Millisecond)
	return c
}

// rawServer serves a stream over a bare TCP listener so the status line can be
// anything, including things net/http would never produce itself.
func rawServer(t *testing.T, statusLine string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				for {
					line, err := br.ReadString('\n')
					if err != nil {
						return
					}
					if line == "\r\n" || line == "\n" {
						break
					}
				}
				fmt.Fprintf(c, "%s\r\n"+
					"Content-Type: audio/mpeg\r\n"+
					"icy-br: 128\r\n"+
					"icy-name: Test Radio\r\n"+
					"\r\n", statusLine)

				payload := bytes.Repeat([]byte{0xAA}, 4096)
				for {
					if _, err := c.Write(payload); err != nil {
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}(conn)
		}
	}()

	return "http://" + ln.Addr().String() + "/stream"
}

func TestClientAcceptsShoutcastStatusLine(t *testing.T) {
	url := rawServer(t, "ICY 200 OK")

	resp, err := newClient(testMonitorConfig()).Get(url)
	if err != nil {
		t.Fatalf("Shoutcast status line rejected: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("icy-br"); got != "128" {
		t.Errorf("icy-br = %q, want 128", got)
	}
	if got := resp.Header.Get("icy-name"); got != "Test Radio" {
		t.Errorf("icy-name = %q, want %q", got, "Test Radio")
	}

	// The rewrite must not eat any of the audio that follows.
	buf := make([]byte, 4096)
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatalf("read body: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{0xAA}, 4096)) {
		t.Error("body bytes were corrupted by the status line rewrite")
	}
}

func TestClientStillHandlesPlainHTTP(t *testing.T) {
	url := rawServer(t, "HTTP/1.0 200 OK")

	resp, err := newClient(testMonitorConfig()).Get(url)
	if err != nil {
		t.Fatalf("plain HTTP rejected: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}
	buf := make([]byte, 4096)
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		t.Fatalf("read body: %v", err)
	}
	if !bytes.Equal(buf, bytes.Repeat([]byte{0xAA}, 4096)) {
		t.Error("body bytes were corrupted")
	}
}

func TestClientPropagatesErrorStatus(t *testing.T) {
	url := rawServer(t, "ICY 404 Not Found")

	resp, err := newClient(testMonitorConfig()).Get(url)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}
