package utils

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
)

// SendHTTPResponse writes an HTTP response with a text body.
func SendHTTPResponse(conn net.Conn, statusCode int, statusText string, body string, contentType string) {
	sendResponse(conn, statusCode, statusText, []byte(body), contentType)
}

func sendResponse(conn net.Conn, statusCode int, statusText string, body []byte, contentType string) {
	if contentType == "" {
		contentType = "text/plain"
	}

	response := &http.Response{
		StatusCode:    statusCode,
		Status:        fmt.Sprintf("%d %s", statusCode, statusText),
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        make(http.Header),
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Close:         true,
	}
	response.Header.Set("Content-Type", contentType)
	if err := response.Write(conn); err != nil {
		log.Printf("Failed to write HTTP response: %v", err)
	}
}

// 200 OK with text body
func Send200OK(conn net.Conn, body string, contentType string) {
	SendHTTPResponse(conn, 200, "OK", body, contentType)
}

// Send200OKBytes writes a successful HTTP response with a binary body.
func Send200OKBytes(conn net.Conn, body []byte, contentType string) {
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	sendResponse(conn, http.StatusOK, "OK", body, contentType)
}

// 400 Bad Request
func Send400BadRequest(conn net.Conn, msg string) {
	if msg == "" {
		msg = "Bad Request"
	}
	SendHTTPResponse(conn, 400, "Bad Request", msg, "text/plain")
}

// 404 Not Found
func Send404NotFound(conn net.Conn, msg string) {
	if msg == "" {
		msg = "File Not Found"
	}
	SendHTTPResponse(conn, 404, "Not Found", msg, "text/plain")
}

// 500 Internal Server Error
func Send500InternalError(conn net.Conn, msg string) {
	if msg == "" {
		msg = "Internal Server Error"
	}
	SendHTTPResponse(conn, 500, "Internal Server Error", msg, "text/plain")
}

// 501 Not Implemented
func Send501NotImplemented(conn net.Conn, msg string) {
	if msg == "" {
		msg = "Method Not Implemented"
	}
	SendHTTPResponse(conn, 501, "Not Implemented", msg, "text/plain")
}

// 503 Service Unavailable
func Send503ServiceUnavailable(conn net.Conn, msg string) {
	if msg == "" {
		msg = "Service Unavailable"
	}
	SendHTTPResponse(conn, 503, "Service Unavailable", msg, "text/plain")
}
