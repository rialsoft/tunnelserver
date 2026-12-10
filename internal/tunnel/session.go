package tunnel

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rialsoft/tunnelserver/internal/protocol"
)

// Run drives the client WebSocket until it closes, the context is cancelled,
// or a protocol error occurs. It owns the single reader and writer goroutines.
func (s *Session) Run(ctx context.Context) error {
	if s.ws == nil {
		return fmt.Errorf("session has no websocket")
	}
	s.SetOnline(true)
	defer func() {
		s.SetOnline(false)
		s.stop(nil)
	}()

	s.ws.SetReadDeadline(time.Now().Add(s.PongWait))
	s.ws.SetPongHandler(func(string) error {
		return s.ws.SetReadDeadline(time.Now().Add(s.PongWait))
	})

	writeDone := make(chan error, 1)
	go s.writeLoop(writeDone)
	go s.pingLoop()

	var runErr error
	for {
		mt, b, err := s.ws.ReadMessage()
		if err != nil {
			runErr = fmt.Errorf("read control: %w", err)
			break
		}
		if err := s.handleFrame(ctx, mt, b); err != nil {
			runErr = err
			break
		}
		select {
		case <-ctx.Done():
			runErr = ctx.Err()
			s.stop(runErr)
			<-writeDone
			return runErr
		default:
		}
	}
	s.stop(runErr)
	<-writeDone
	return runErr
}

func (s *Session) writeLoop(done chan<- error) {
	for {
		var f outFrame
		select {
		case f = <-s.writeCh:
		case <-s.closed:
			done <- nil
			return
		}
		if s.ws == nil {
			continue
		}
		s.ws.SetWriteDeadline(time.Now().Add(s.WriteWait))
		var err error
		if f.msg != nil {
			err = protocol.WriteControl(s.ws, *f.msg)
		} else {
			err = s.ws.WriteMessage(websocket.BinaryMessage, f.chunk)
		}
		if err != nil {
			wrapped := fmt.Errorf("write: %w", err)
			s.stop(wrapped)
			done <- wrapped
			return
		}
	}
}

func (s *Session) pingLoop() {
	ticker := time.NewTicker(s.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if s.ws == nil {
				return
			}
			// gorilla's WriteControl is safe alongside the writer goroutine.
			if err := s.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(s.WriteWait)); err != nil {
				s.stop(fmt.Errorf("ping: %w", err))
				return
			}
		case <-s.closed:
			return
		}
	}
}

func (s *Session) handleFrame(ctx context.Context, mt int, b []byte) error {
	switch mt {
	case websocket.TextMessage:
		m, err := protocol.DecodeControl(b)
		if err != nil {
			return err
		}
		switch m.Type {
		case protocol.TypeResponseStart:
			s.finishStart(m.ID, streamStart{status: m.Status, header: m.Headers})
		case protocol.TypeStreamError:
			s.finishStart(m.ID, streamStart{err: fmt.Errorf("stream error from client: %s", m.Message)})
		case protocol.TypeError:
			return fmt.Errorf("client error %s: %s", m.Code, m.Message)
		case protocol.TypeClose:
			return fmt.Errorf("client closed session: %s", m.Message)
		}
	case websocket.BinaryMessage:
		id, payload, err := protocol.DecodeChunk(b)
		if err != nil {
			return err
		}
		return s.deliver(ctx, id, payload)
	}
	return nil
}

func (s *Session) lookupStream(id uint64) *stream {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.streams[id]
	if st != nil {
		st.last = time.Now()
	}
	return st
}

func (s *Session) finishStart(id uint64, res streamStart) {
	st := s.lookupStream(id)
	if st == nil {
		return
	}
	timer := time.NewTimer(s.IdleTimeout)
	defer timer.Stop()
	select {
	case st.start <- res:
	case <-s.closed:
	case <-timer.C:
	}
}

func (s *Session) deliver(ctx context.Context, id uint64, payload []byte) error {
	st := s.lookupStream(id)
	if st == nil {
		return nil
	}
	timer := time.NewTimer(s.IdleTimeout)
	defer timer.Stop()
	select {
	case st.data <- payload:
		if len(payload) == 0 {
			s.removeStream(id)
		}
		return nil
	case <-s.closed:
		return s.err()
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("stream idle timeout")
	}
}

func (s *Session) removeStream(id uint64) {
	s.mu.Lock()
	delete(s.streams, id)
	s.mu.Unlock()
}

func (s *Session) err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closeErr != nil {
		return s.closeErr
	}
	return fmt.Errorf("session closed")
}

func (s *Session) stop(cause error) error {
	var ret error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		if cause != nil && s.closeErr == nil {
			s.closeErr = cause
		}
		if s.closeErr == nil {
			s.closeErr = fmt.Errorf("session closed")
		}
		err := s.closeErr
		s.online = false
		streams := s.streams
		s.streams = make(map[uint64]*stream)
		s.mu.Unlock()

		// Queue terminal markers before signalling close so a reader that
		// observes the close can still drain an EOF for its stream.
		for _, st := range streams {
			select {
			case st.start <- streamStart{err: err}:
			default:
			}
			select {
			case st.data <- nil:
			default:
			}
		}
		close(s.closed)
		if s.ws != nil {
			ret = s.ws.Close()
		}
	})
	return ret
}

// Close terminates the session and fails every in-flight stream.
func (s *Session) Close() error {
	return s.stop(nil)
}

// RoundTrip sends one public request to the client and returns its response
// headers plus a streaming response body. Body chunks are never buffered to
// completion; the returned reader yields each chunk as it arrives.
func (s *Session) RoundTrip(ctx context.Context, req protocol.Message, body io.Reader) (int, http.Header, io.ReadCloser, error) {
	id := req.ID
	if id == 0 {
		id = protocol.NewID()
	}
	st := &stream{
		id:    id,
		start: make(chan streamStart, 1),
		data:  make(chan []byte, 16),
		last:  time.Now(),
	}

	s.mu.Lock()
	if s.closeErr != nil {
		err := s.closeErr
		s.mu.Unlock()
		return 0, nil, nil, err
	}
	if s.MaxStreams < 1 || len(s.streams) >= s.MaxStreams {
		s.mu.Unlock()
		return 0, nil, nil, fmt.Errorf("max streams reached (%d)", s.MaxStreams)
	}
	s.streams[id] = st
	s.mu.Unlock()

	req.V = protocol.Version
	req.Type = protocol.TypeRequest
	req.ID = id
	if err := s.enqueue(&req); err != nil {
		s.removeStream(id)
		return 0, nil, nil, err
	}
	if req.HasBody {
		buf := make([]byte, protocol.MaxChunkBytes)
		for {
			n, readErr := body.Read(buf)
			if n > 0 {
				if err := s.enqueueChunk(id, buf[:n]); err != nil {
					s.removeStream(id)
					return 0, nil, nil, err
				}
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				s.removeStream(id)
				return 0, nil, nil, readErr
			}
		}
		if err := s.enqueueChunk(id, nil); err != nil {
			s.removeStream(id)
			return 0, nil, nil, err
		}
	}

	timer := time.NewTimer(s.IdleTimeout)
	defer timer.Stop()
	select {
	case res := <-st.start:
		if res.err != nil {
			s.removeStream(id)
			return 0, nil, nil, res.err
		}
		return res.status, res.header, &streamBody{session: s, id: id, st: st}, nil
	case <-ctx.Done():
		s.removeStream(id)
		return 0, nil, nil, ctx.Err()
	case <-s.closed:
		s.removeStream(id)
		return 0, nil, nil, s.err()
	case <-timer.C:
		s.removeStream(id)
		return 0, nil, nil, fmt.Errorf("stream start timeout")
	}
}

func (s *Session) enqueue(m *protocol.Message) error {
	select {
	case s.writeCh <- outFrame{msg: m}:
		return nil
	case <-s.closed:
		return s.err()
	}
}

func (s *Session) enqueueChunk(id uint64, payload []byte) error {
	f := outFrame{chunk: protocol.EncodeChunk(id, payload)}
	select {
	case s.writeCh <- f:
		return nil
	case <-s.closed:
		return s.err()
	}
}

// streamBody is the client's response body. A nil chunk marks EOF.
type streamBody struct {
	session *Session
	id      uint64
	st      *stream
	pending []byte
	once    sync.Once
}

// takeBuffered consumes a chunk that has already arrived. The bool reports
// whether one was available; eof means the zero-length end-of-stream marker.
func (b *streamBody) takeBuffered(p []byte) (n int, ok bool, eof bool) {
	select {
	case chunk := <-b.st.data:
		if len(chunk) == 0 {
			return 0, true, true
		}
		n = copy(p, chunk)
		if n < len(chunk) {
			b.pending = append(b.pending[:0], chunk[n:]...)
		}
		return n, true, false
	default:
		return 0, false, false
	}
}

func (b *streamBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(b.pending) > 0 {
		n := copy(p, b.pending)
		b.pending = b.pending[n:]
		return n, nil
	}
	// Prefer already-arrived chunks over a concurrent session close: the peer
	// commonly closes its socket immediately after sending the EOF chunk.
	if n, ok, eof := b.takeBuffered(p); ok {
		if eof {
			return 0, io.EOF
		}
		return n, nil
	}
	timer := time.NewTimer(b.session.IdleTimeout)
	defer timer.Stop()
	select {
	case chunk := <-b.st.data:
		if len(chunk) == 0 {
			return 0, io.EOF
		}
		n := copy(p, chunk)
		if n < len(chunk) {
			b.pending = append(b.pending[:0], chunk[n:]...)
		}
		return n, nil
	case <-b.session.closed:
		// The close case can win a select even when a queued EOF is ready.
		if n, ok, eof := b.takeBuffered(p); ok {
			if eof {
				return 0, io.EOF
			}
			return n, nil
		}
		return 0, io.ErrClosedPipe
	case <-timer.C:
		return 0, fmt.Errorf("stream read timeout")
	}
}

func (b *streamBody) Close() error {
	b.once.Do(func() { b.session.removeStream(b.id) })
	return nil
}
