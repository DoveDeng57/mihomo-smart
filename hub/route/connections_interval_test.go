package route

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	mhttp "github.com/metacubex/http"
	mhttptest "github.com/metacubex/http/httptest"
)

func TestParseConnectionsInterval(t *testing.T) {
	valid := map[string]int64{
		"":     1000,
		"1000": 1000,
		"50":   50,
		"1":    1,
	}
	for raw, want := range valid {
		got, err := parseConnectionsInterval(raw)
		if err != nil || got != want {
			t.Fatalf("parseConnectionsInterval(%q) = %d, %v; want %d", raw, got, err, want)
		}
	}
	invalid := []string{"0", "-1", "-1000", "abc", "1.5", " 1000", "1000 ", strconv.FormatInt(maxConnectionsIntervalMS+1, 10), "999999999999999999999999999999"}
	for _, raw := range invalid {
		if _, err := parseConnectionsInterval(raw); err == nil {
			t.Fatalf("parseConnectionsInterval(%q) should fail", raw)
		}
	}
}

func TestGetConnectionsInvalidIntervalReturns400NoPanic(t *testing.T) {
	handler := connectionRouter()
	for _, interval := range []string{"0", "-1", "abc", "1.5", strconv.FormatInt(maxConnectionsIntervalMS+1, 10)} {
		t.Run(interval, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("handler panicked for interval=%s: %v", interval, r)
				}
			}()
			req := mhttptest.NewRequest(mhttp.MethodGet, "/?interval="+interval, nil)
			req.Header.Set("Upgrade", "websocket")
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
			req.Header.Set("Sec-WebSocket-Version", "13")
			rec := mhttptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != mhttp.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestGetConnectionsNonWebSocketIgnoresInterval(t *testing.T) {
	handler := connectionRouter()
	req := mhttptest.NewRequest(mhttp.MethodGet, "/?interval=0", nil)
	rec := mhttptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != mhttp.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "connections") {
		t.Fatalf("unexpected snapshot body: %s", rec.Body.String())
	}
}

func readWSFrame(r *bufio.Reader) (string, error) {
	header := make([]byte, 2)
	if _, err := io.ReadFull(r, header); err != nil {
		return "", err
	}
	length := int(header[1] & 0x7f)
	switch length {
	case 126:
		ext := make([]byte, 2)
		if _, err := io.ReadFull(r, ext); err != nil {
			return "", err
		}
		length = int(binary.BigEndian.Uint16(ext))
	case 127:
		ext := make([]byte, 8)
		if _, err := io.ReadFull(r, ext); err != nil {
			return "", err
		}
		length = int(binary.BigEndian.Uint64(ext))
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return "", err
	}
	return string(payload), nil
}

func TestGetConnectionsWebSocketValidIntervalAndDefault(t *testing.T) {
	handler := connectionRouter()
	server := mhttptest.NewServer(handler)
	defer server.Close()

	for _, query := range []string{"?interval=50", ""} {
		t.Run("query="+query, func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", strings.TrimPrefix(server.URL, "http://"), 2*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			req := fmt.Sprintf("GET /%s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
				query, strings.TrimPrefix(server.URL, "http://"))
			if _, err := conn.Write([]byte(req)); err != nil {
				t.Fatal(err)
			}
			br := bufio.NewReader(conn)
			resp, err := mhttp.ReadResponse(br, nil)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != mhttp.StatusSwitchingProtocols {
				t.Fatalf("handshake status = %d", resp.StatusCode)
			}
			frame, err := readWSFrame(br)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(frame, "downloadTotal") || !strings.Contains(frame, "connections") {
				t.Fatalf("unexpected first snapshot frame: %s", frame)
			}
		})
	}
}
