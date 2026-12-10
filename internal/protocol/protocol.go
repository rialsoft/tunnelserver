// Package protocol defines the versioned RaylTunnel wire contract.
// This file is intentionally kept byte-for-byte identical in the
// tunnelserver and tunnelclient repositories.
package protocol

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const (
	Version              = 1
	Subprotocol          = "rayltunnel.1"
	ControlPath          = "/_rayltunnel/connect"
	MaxControlFrameBytes = 1 << 20   // 1 MiB
	MaxChunkBytes        = 256 << 10 // 256 KiB
	IDBytes              = 8         // uint64, big-endian
)

const (
	TypeRegister      = "register"
	TypeRegistered    = "registered"
	TypeRequest       = "request"
	TypeResponseStart = "response_start"
	TypeStreamError   = "stream_error"
	TypeError         = "error"
	TypeClose         = "close"
)

// RouteSpec maps a public path prefix to a local target address.
type RouteSpec struct {
	Prefix      string `json:"prefix"`
	Target      string `json:"target"`
	StripPrefix bool   `json:"strip_prefix"`
}

// Message is the JSON envelope carried in WebSocket text frames.
type Message struct {
	V         int         `json:"v"`
	Type      string      `json:"type"`
	ID        uint64      `json:"id,omitempty"`
	Method    string      `json:"method,omitempty"`
	Path      string      `json:"path,omitempty"`
	RawQuery  string      `json:"raw_query,omitempty"`
	Headers   http.Header `json:"headers,omitempty"`
	HasBody   bool        `json:"has_body,omitempty"`
	Status    int         `json:"status,omitempty"`
	SessionID string      `json:"session_id,omitempty"`
	Routes    []RouteSpec `json:"routes,omitempty"`
	BaseURL   string      `json:"base_url,omitempty"`
	Code      string      `json:"code,omitempty"`
	Message   string      `json:"message,omitempty"`
}

var knownTypes = map[string]bool{
	TypeRegister: true, TypeRegistered: true, TypeRequest: true,
	TypeResponseStart: true, TypeStreamError: true, TypeError: true, TypeClose: true,
}

// NewID returns a random request ID.
func NewID() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failure is extraordinary; a time-derived ID still
		// avoids collisions within a single process.
		return uint64(time.Now().UnixNano())
	}
	return binary.BigEndian.Uint64(b[:])
}

// EncodeChunk prefixes payload with the 8-byte big-endian stream ID.
func EncodeChunk(id uint64, payload []byte) []byte {
	if len(payload) > MaxChunkBytes {
		payload = payload[:MaxChunkBytes]
	}
	b := make([]byte, IDBytes+len(payload))
	binary.BigEndian.PutUint64(b[:IDBytes], id)
	copy(b[IDBytes:], payload)
	return b
}

// DecodeChunk splits a binary frame into its stream ID and payload.
// A zero-length payload is the end-of-stream marker.
func DecodeChunk(b []byte) (uint64, []byte, error) {
	if len(b) < IDBytes {
		return 0, nil, fmt.Errorf("chunk frame too short: %d bytes", len(b))
	}
	payload := b[IDBytes:]
	if len(payload) > MaxChunkBytes {
		return 0, nil, fmt.Errorf("chunk payload too large: %d bytes", len(payload))
	}
	id := binary.BigEndian.Uint64(b[:IDBytes])
	out := make([]byte, len(payload))
	copy(out, payload)
	return id, out, nil
}

// DecodeControl validates and parses a JSON control frame.
func DecodeControl(b []byte) (Message, error) {
	var m Message
	if len(b) == 0 {
		return m, fmt.Errorf("empty control frame")
	}
	if len(b) > MaxControlFrameBytes {
		return m, fmt.Errorf("control frame too large: %d bytes", len(b))
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, fmt.Errorf("invalid control frame: %w", err)
	}
	if m.V != Version {
		return m, fmt.Errorf("unsupported protocol version: %d", m.V)
	}
	if !knownTypes[m.Type] {
		return m, fmt.Errorf("unknown control type: %q", m.Type)
	}
	return m, nil
}

// ReadControl reads and decodes the next text frame from ws.
func ReadControl(ws *websocket.Conn) (Message, error) {
	mt, b, err := ws.ReadMessage()
	if err != nil {
		return Message{}, err
	}
	if mt != websocket.TextMessage {
		return Message{}, fmt.Errorf("expected text control frame, got message type %d", mt)
	}
	return DecodeControl(b)
}

// WriteControl marshals and writes a JSON control frame.
func WriteControl(ws *websocket.Conn, m Message) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if len(b) > MaxControlFrameBytes {
		return fmt.Errorf("control frame too large: %d bytes", len(b))
	}
	return ws.WriteMessage(websocket.TextMessage, b)
}

// StripPath removes prefix from path only on a path-segment boundary.
func StripPath(path, prefix string) string {
	if prefix == "" || path == "" {
		return path
	}
	if path == prefix {
		return "/"
	}
	if strings.HasPrefix(path, prefix) && (len(path) == len(prefix) || path[len(prefix)] == '/') {
		stripped := path[len(prefix):]
		if stripped == "" {
			return "/"
		}
		return stripped
	}
	return path
}
