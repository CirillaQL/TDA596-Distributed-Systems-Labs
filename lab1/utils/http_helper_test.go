package utils

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestHTTPResponses(t *testing.T) {
	cases := []struct {
		name, status, body, contentType string
		send                            func(net.Conn)
	}{
		{"text", "200 OK", "你好", "text/plain", func(c net.Conn) { Send200OK(c, "你好", "") }},
		{"empty", "200 OK", "", "text/plain", func(c net.Conn) { Send200OK(c, "", "") }},
		{"binary", "200 OK", "\x00\xff\x01", "application/octet-stream", func(c net.Conn) { Send200OKBytes(c, []byte{0, 255, 1}, "") }},
		{"css", "200 OK", "body{}", "text/css", func(c net.Conn) { Send200OKBytes(c, []byte("body{}"), "text/css") }},
		{"created", "201 Created", `{"id":0}`, "application/json", func(c net.Conn) { SendHTTPResponse(c, 201, "Created", `{"id":0}`, "application/json") }},
		{"no content", "204 No Content", "", "text/plain", func(c net.Conn) { SendHTTPResponse(c, 204, "No Content", "", "") }},
		{"bad request", "400 Bad Request", "Bad Request", "text/plain", func(c net.Conn) { Send400BadRequest(c, "") }},
		{"not found", "404 Not Found", "Subscriber not found", "text/plain", func(c net.Conn) { Send404NotFound(c, "Subscriber not found") }},
		{"internal error", "500 Internal Server Error", "Internal Server Error", "text/plain", func(c net.Conn) { Send500InternalError(c, "") }},
		{"not implemented", "501 Not Implemented", "Method Not Implemented", "text/plain", func(c net.Conn) { Send501NotImplemented(c, "") }},
		{"unavailable", "503 Service Unavailable", "Service Unavailable", "text/plain", func(c net.Conn) { Send503ServiceUnavailable(c, "") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, client := net.Pipe()
			defer client.Close()
			if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			go func() {
				defer server.Close()
				tc.send(server)
			}()
			wire, err := io.ReadAll(client)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.HasPrefix(wire, []byte("HTTP/1.1 "+tc.status+"\r\n")) {
				t.Fatalf("unexpected status line: %q", wire)
			}
			response, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(wire)), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if string(body) != tc.body || response.Header.Get("Content-Type") != tc.contentType || !response.Close {
				t.Fatalf("body=%q headers=%v close=%v", body, response.Header, response.Close)
			}
			if response.StatusCode == http.StatusNoContent {
				if response.Header.Get("Content-Length") != "" || len(response.TransferEncoding) != 0 || !bytes.HasSuffix(wire, []byte("\r\n\r\n")) {
					t.Fatalf("204 response must have no body or body framing: %q", wire)
				}
			} else if response.Header.Get("Content-Length") != strconv.Itoa(len([]byte(tc.body))) {
				t.Fatalf("wrong byte length: %v", response.Header)
			}
		})
	}
}
