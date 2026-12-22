package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"kvdb/internal/protocol"
)

// parseRequest converts CLI arguments into a request packet.
func parseRequest(args []string) (protocol.Packet, error) {
	if len(args) != 0 && strings.EqualFold(args[0], "batch") {
		if len(args) == 1 {
			return protocol.Packet{Op: protocol.OpBatch, Request: &protocol.Request{}}, nil
		}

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
//nolint:cyclop,funlen,gocognit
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

	case "get", "del", "ttl":
		if err := checkArgs(params, 0, 1); err != nil {
			return protocol.Packet{}, err
		}
		switch command {
		case "get":
			packet.Op = protocol.OpGet
		case "del":
			packet.Op = protocol.OpDel
		case "ttl":
			packet.Op = protocol.OpTTL
		}
		if len(params) != 0 {
			req.Key = []byte(params[0])
		}

	case "set", "setnx":
		if command == "set" {
			packet.Op = protocol.OpSet
		} else {
			packet.Op = protocol.OpSetNX
		}
		if len(params) == 0 {
			return packet, nil
		}
		//nolint:mnd
		if err := checkArgs(params, 2, 3); err != nil {
			return protocol.Packet{}, err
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

	case "expire":
		//nolint:mnd
		if err := checkArgs(params, 0, 2); err != nil {
			return protocol.Packet{}, err
		}

		packet.Op = protocol.OpExpire
		if len(params) != 0 {
			req.Key = []byte(params[0])
		}
		//nolint:mnd
		if len(params) == 2 {
			ttl, err := parseTTL(params[1])
			if err != nil {
				return protocol.Packet{}, err
			}
			req.TTLMs = ttl
		}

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

	return ttl, nil
}
