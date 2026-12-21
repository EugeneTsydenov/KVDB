package main

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"kvdb/internal/protocol"
)

// parseRequest converts CLI arguments into a request packet.
func parseRequest(args []string) (protocol.Packet, error) {
	if len(args) != 0 && strings.EqualFold(args[0], "batch") {
		return parseBatch(args[1:])
	}

	return parseCommand(args)
}

// splitCommandLine separates arguments on whitespace outside single or double quotes.
func splitCommandLine(line string) ([]string, error) {
	var args []string
	var arg strings.Builder
	var quote byte
	inArg := false
	for i := range len(line) {
		ch := line[i]
		if quote != 0 {
			if ch == quote {
				quote = 0
			} else {
				arg.WriteByte(ch)
			}

			continue
		}

		switch ch {
		case '\'', '"':
			quote = ch
			inArg = true
		case ' ', '\t', '\r':
			if inArg {
				args = append(args, arg.String())
				arg.Reset()
				inArg = false
			}
		default:
			arg.WriteByte(ch)
			inArg = true
		}
	}
	if quote != 0 {
		return nil, errors.New("unterminated quoted argument")
	}
	if inArg {
		args = append(args, arg.String())
	}

	return args, nil
}

// parseCommand parses the arguments of a single database command.
//
//nolint:cyclop,funlen
func parseCommand(args []string) (protocol.Packet, error) {
	if len(args) == 0 {
		return protocol.Packet{}, errors.New("command is required")
	}

	req := &protocol.Request{}
	packet := protocol.Packet{Request: req}
	command := strings.ToLower(args[0])
	params := args[1:]

	switch command {
	case "ping", "multi", "exec", "discard":
		if err := checkArgs(params, 0, 0); err != nil {
			return protocol.Packet{}, err
		}
		switch command {
		case "ping":
			packet.Op = protocol.OpPing
		case "multi":
			packet.Op = protocol.OpMulti
		case "exec":
			packet.Op = protocol.OpExec
		case "discard":
			packet.Op = protocol.OpDiscard
		}

	case "get":
		if err := checkArgs(params, 1, 1); err != nil {
			return protocol.Packet{}, err
		}
		packet.Op = protocol.OpGet
		req.Key = []byte(params[0])

	case "set", "setnx":
		//nolint:mnd
		if err := checkArgs(params, 2, 3); err != nil {
			return protocol.Packet{}, err
		}

		if command == "set" {
			packet.Op = protocol.OpSet
		} else {
			packet.Op = protocol.OpSetNX
		}

		req.Key = []byte(params[0])
		req.Value = []byte(params[1])

		//nolint:mnd
		if len(params) == 3 {
			ttl, err := parseTTL(params[2])
			if err != nil {
				return protocol.Packet{}, err
			}
			req.TTLMs = ttl
		}

	case "del":
		if err := checkArgs(params, 1, 1); err != nil {
			return protocol.Packet{}, err
		}
		packet.Op = protocol.OpDel
		req.Key = []byte(params[0])

	case "ttl":
		if err := checkArgs(params, 1, 1); err != nil {
			return protocol.Packet{}, err
		}
		packet.Op = protocol.OpTTL
		req.Key = []byte(params[0])

	case "expire":
		//nolint:mnd
		if err := checkArgs(params, 2, 2); err != nil {
			return protocol.Packet{}, err
		}

		ttl, err := parseTTL(params[1])
		if err != nil {
			return protocol.Packet{}, err
		}
		if ttl == 0 {
			return protocol.Packet{}, errors.New("EXPIRE requires a positive TTL")
		}

		packet.Op = protocol.OpExpire
		req.Key = []byte(params[0])
		req.TTLMs = ttl

	case "keys":
		if err := checkArgs(params, 1, 1); err != nil {
			return protocol.Packet{}, err
		}

		packet.Op = protocol.OpKeys
		req.Pattern = params[0]

	default:
		return protocol.Packet{}, fmt.Errorf("unknown command: %s", command)
	}

	return packet, nil
}

func checkArgs(args []string, minim, maxim int) error {
	if len(args) < minim || len(args) > maxim {
		return fmt.Errorf(
			"invalid number of arguments: expected %d to %d, got %d",
			minim, maxim, len(args),
		)
	}

	return nil
}

func parseTTL(value string) (uint64, error) {
	ttl, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid TTL %q: %w", value, err)
	}

	const maxTTLMs = uint64(math.MaxInt64 / int64(time.Millisecond))
	if ttl > maxTTLMs {
		return 0, fmt.Errorf("TTL exceeds maximum %d ms", maxTTLMs)
	}

	return ttl, nil
}
