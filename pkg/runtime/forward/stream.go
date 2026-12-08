package forward

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
)

var ErrRemoteStream = errors.New("forward: remote stream failed")
var ErrStreamProtocol = errors.New("forward: invalid stream frame")

const streamChunk = 16 * 1024
const dataRecord byte = 1
const eofRecord byte = 2
const errorRecord byte = 3

// Explicit EOF/error records preserve truncation and failure through a byte-stream tunnel.
type framedStream struct {
	channel             tunnel.Channel
	readMu, writeMu     sync.Mutex
	remaining           int
	readErr             error
	writeClosed, broken bool
}

func newFramedStream(channel tunnel.Channel) *framedStream { return &framedStream{channel: channel} }
func (s *framedStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if s.readErr != nil {
		return 0, s.readErr
	}
	if s.remaining == 0 {
		var header [5]byte
		if _, err := io.ReadFull(s.channel, header[:]); err != nil {
			s.readErr = truncated(err)
			return 0, s.readErr
		}
		size := binary.BigEndian.Uint32(header[1:])
		switch header[0] {
		case dataRecord:
			if size == 0 || size > streamChunk {
				s.readErr = ErrStreamProtocol
				return 0, s.readErr
			}
			s.remaining = int(size)
		case eofRecord:
			if size != 0 {
				s.readErr = ErrStreamProtocol
			} else {
				s.readErr = io.EOF
			}
			return 0, s.readErr
		case errorRecord:
			if size != 0 {
				s.readErr = ErrStreamProtocol
			} else {
				s.readErr = ErrRemoteStream
			}
			return 0, s.readErr
		default:
			s.readErr = ErrStreamProtocol
			return 0, s.readErr
		}
	}
	count := len(p)
	if count > s.remaining {
		count = s.remaining
	}
	n, err := io.ReadFull(s.channel, p[:count])
	s.remaining -= n
	if err != nil {
		s.readErr = truncated(err)
		return n, s.readErr
	}
	return n, nil
}
func truncated(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if n < 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
func (s *framedStream) record(kind byte, data []byte) error {
	var header [5]byte
	header[0] = kind
	binary.BigEndian.PutUint32(header[1:], uint32(len(data)))
	if err := writeAll(s.channel, header[:]); err != nil {
		s.broken = true
		return err
	}
	if err := writeAll(s.channel, data); err != nil {
		s.broken = true
		return err
	}
	return nil
}
func (s *framedStream) Write(p []byte) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.writeClosed || s.broken {
		return 0, io.ErrClosedPipe
	}
	count := 0
	for count < len(p) {
		size := len(p) - count
		if size > streamChunk {
			size = streamChunk
		}
		if err := s.record(dataRecord, p[count:count+size]); err != nil {
			return count, err
		}
		count += size
	}
	return count, nil
}
func (s *framedStream) CloseWrite() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.writeClosed {
		return nil
	}
	s.writeClosed = true
	if s.broken {
		return io.ErrClosedPipe
	}
	if err := s.record(eofRecord, nil); err != nil {
		return err
	}
	if closer, ok := s.channel.(closeWriter); ok {
		if err := closer.CloseWrite(); err != nil {
			return err
		}
		return s.channel.Flush()
	}
	return ErrHalfCloseUnsupported
}
func (s *framedStream) CloseWithError(cause error) error {
	if cause == nil {
		return s.CloseWrite()
	}
	// Bound best-effort error signaling even when the other copy is stuck writing.
	_ = s.channel.SetWriteDeadline(time.Now().Add(250 * time.Millisecond))
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.writeClosed {
		return nil
	}
	s.writeClosed = true
	if s.broken {
		return io.ErrClosedPipe
	}
	if err := s.record(errorRecord, nil); err != nil {
		return err
	}
	return s.channel.Flush()
}
func (s *framedStream) Close() error { return s.channel.Close() }
func (s *framedStream) SetReadDeadline(deadline time.Time) error {
	return s.channel.SetReadDeadline(deadline)
}
func (s *framedStream) SetWriteDeadline(deadline time.Time) error {
	return s.channel.SetWriteDeadline(deadline)
}
