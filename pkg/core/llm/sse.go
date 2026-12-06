package llm

import (
	"bufio"
	"bytes"
	"io"
)

const maxSSELineBytes = 1 << 20 // 1 MiB bounded line size

// sse reads Server-Sent Events from a stream into a reusable byte buffer.
type sse struct {
	sc  *bufio.Scanner
	buf bytes.Buffer
}

func newSSE(r io.Reader) *sse {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 8<<10), maxSSELineBytes)
	return &sse{sc: sc}
}

// next returns the next SSE frame's joined data payload, returning false at EOF.
func (s *sse) next() ([]byte, bool, error) {
	s.buf.Reset()
	for s.sc.Scan() {
		line := bytes.TrimSuffix(s.sc.Bytes(), []byte{'\r'})
		if len(line) == 0 {
			if s.buf.Len() > 0 {
				return s.buf.Bytes(), true, nil
			}
			continue
		}
		if line[0] == ':' {
			continue
		}
		if rest, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			rest = bytes.TrimPrefix(rest, []byte{' '})
			if s.buf.Len() > 0 {
				s.buf.WriteByte('\n')
			}
			s.buf.Write(rest)
		}
	}
	if err := s.sc.Err(); err != nil {
		return nil, false, err
	}
	if s.buf.Len() > 0 {
		return s.buf.Bytes(), true, nil
	}
	return nil, false, nil
}
