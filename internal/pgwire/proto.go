// Package pgwire serves the engine over the PostgreSQL frontend/backend
// protocol, version 3.0: startup, authentication (trust, cleartext, MD5,
// SCRAM-SHA-256), ParameterStatus, the simple query protocol and the
// extended query protocol (Parse/Bind/Describe/Execute/Sync) with $n
// parameters and binary formats.
package pgwire

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Protocol codes sent in place of a version in the startup packet.
const (
	protoV3       = 196608
	sslRequest    = 80877103
	gssEncRequest = 80877104
	cancelRequest = 80877102

	maxMessage = 1 << 30
)

// reader reads protocol messages.
type reader struct {
	r   *bufio.Reader
	hdr [5]byte
}

// startup reads the untyped startup packet.
func (r *reader) startup() ([]byte, error) {
	if _, err := io.ReadFull(r.r, r.hdr[:4]); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint32(r.hdr[:4]))
	if n < 8 || n > 10000 {
		return nil, fmt.Errorf("invalid startup packet length %d", n)
	}
	b := make([]byte, n-4)
	_, err := io.ReadFull(r.r, b)
	return b, err
}

// next reads one typed message.
func (r *reader) next() (byte, []byte, error) {
	if _, err := io.ReadFull(r.r, r.hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(r.hdr[1:]))
	if n < 4 || n > maxMessage {
		return 0, nil, fmt.Errorf("invalid message length %d", n)
	}
	b := make([]byte, n-4)
	_, err := io.ReadFull(r.r, b)
	return r.hdr[0], b, err
}

// buf decodes a message body.
type buf struct {
	b   []byte
	err error
}

var errShort = errors.New("malformed message: unexpected end of data")

func (m *buf) int32() int32 {
	if len(m.b) < 4 {
		m.err = errShort
		return 0
	}
	v := int32(binary.BigEndian.Uint32(m.b))
	m.b = m.b[4:]
	return v
}

func (m *buf) int16() int16 {
	if len(m.b) < 2 {
		m.err = errShort
		return 0
	}
	v := int16(binary.BigEndian.Uint16(m.b))
	m.b = m.b[2:]
	return v
}

func (m *buf) byte() byte {
	if len(m.b) < 1 {
		m.err = errShort
		return 0
	}
	v := m.b[0]
	m.b = m.b[1:]
	return v
}

func (m *buf) string() string {
	for i, c := range m.b {
		if c == 0 {
			s := string(m.b[:i])
			m.b = m.b[i+1:]
			return s
		}
	}
	m.err = errShort
	return ""
}

func (m *buf) bytes(n int) []byte {
	if n < 0 || len(m.b) < n {
		m.err = errShort
		return nil
	}
	v := m.b[:n]
	m.b = m.b[n:]
	return v
}

// writer builds and buffers backend messages.
type writer struct {
	w   *bufio.Writer
	msg []byte
}

func (w *writer) start(t byte) {
	w.msg = append(w.msg[:0], t, 0, 0, 0, 0)
}

func (w *writer) int32(v int32) { w.msg = binary.BigEndian.AppendUint32(w.msg, uint32(v)) }
func (w *writer) int16(v int16) { w.msg = binary.BigEndian.AppendUint16(w.msg, uint16(v)) }
func (w *writer) byte(v byte)   { w.msg = append(w.msg, v) }
func (w *writer) bytes(v []byte) {
	w.msg = append(w.msg, v...)
}
func (w *writer) string(s string) {
	w.msg = append(w.msg, s...)
	w.msg = append(w.msg, 0)
}

// end finishes the message and queues it for sending.
func (w *writer) end() error {
	binary.BigEndian.PutUint32(w.msg[1:5], uint32(len(w.msg)-1))
	_, err := w.w.Write(w.msg)
	return err
}

func (w *writer) flush() error { return w.w.Flush() }

// simple sends a message with an empty body.
func (w *writer) simple(t byte) error {
	w.start(t)
	return w.end()
}
