//go:build redis_diff && unix

package server

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

// RESP2 codec for replies exercised by this suite. Strings are kept as bytes in Go strings.
type respReply struct {
	kind     byte
	text     string
	number   int64
	children []respReply
}

func (r respReply) String() string {
	switch r.kind {
	case ':':
		return fmt.Sprintf(":%d", r.number)
	case '*':
		return fmt.Sprintf("*%v", r.children)
	case '_':
		return fmt.Sprintf("%c-1", r.text[0])
	default:
		return fmt.Sprintf("%c%q", r.kind, r.text)
	}
}

type redisAdapter struct {
	conn  net.Conn
	read  *bufio.Reader
	queue []diffCommand
}

func newRedisAdapter(conn net.Conn) *redisAdapter {
	return &redisAdapter{conn: conn, read: bufio.NewReader(conn)}
}

func (a *redisAdapter) call(args ...string) (respReply, error) {
	if err := a.conn.SetDeadline(time.Now().Add(diffTimeout)); err != nil {
		return respReply{}, err
	}
	var req strings.Builder
	fmt.Fprintf(&req, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&req, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := io.Copy(a.conn, strings.NewReader(req.String())); err != nil {
		return respReply{}, err
	}
	return readRESP(a.read, 0)
}

func readRESP(r *bufio.Reader, depth int) (respReply, error) {
	if depth > 4 {
		return respReply{}, fmt.Errorf("RESP nesting limit")
	}
	line, err := r.ReadSlice('\n')
	if err != nil {
		return respReply{}, err
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		return respReply{}, fmt.Errorf("invalid RESP line %q", line)
	}
	kind, text := line[0], string(line[1:len(line)-2])
	switch kind {
	case '+', '-':
		return respReply{kind: kind, text: text}, nil
	case ':', '$', '*':
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return respReply{}, fmt.Errorf("invalid RESP number %q: %w", text, err)
		}
		if kind == ':' {
			return respReply{kind: kind, number: n}, nil
		}
		if n == -1 {
			return respReply{kind: '_', text: string(kind)}, nil
		}
		if n < 0 {
			return respReply{}, fmt.Errorf("invalid RESP length %d", n)
		}
		if kind == '$' {
			if n > 1<<20 {
				return respReply{}, fmt.Errorf("RESP bulk length %d exceeds test limit", n)
			}
			buf := make([]byte, n+2)
			if _, err := io.ReadFull(r, buf); err != nil {
				return respReply{}, err
			}
			if string(buf[n:]) != "\r\n" {
				return respReply{}, fmt.Errorf("invalid bulk terminator")
			}
			return respReply{kind: kind, text: string(buf[:n])}, nil
		}
		if n > 2048 {
			return respReply{}, fmt.Errorf("RESP array length %d exceeds test limit", n)
		}
		items := make([]respReply, n)
		for i := range items {
			item, err := readRESP(r, depth+1)
			if err != nil {
				return respReply{}, err
			}
			items[i] = item
		}
		return respReply{kind: kind, children: items}, nil
	default:
		return respReply{}, fmt.Errorf("unexpected RESP prefix %q", kind)
	}
}
