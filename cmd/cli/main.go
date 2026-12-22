package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"

	"kvdb/internal/client"
	"kvdb/internal/protocol"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("kvdb", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)

	addr := flags.String("addr", "127.0.0.1:9000", "KVDB server address")
	timeout := flags.Duration("timeout", client.DefaultTimeout, "TCP request timeout")
	interactive := flags.Bool("i", false, "Read commands from stdin over one connection")

	flags.Usage = printUsage

	if err := flags.Parse(args); err != nil {
		return err
	}

	commandArgs := flags.Args()
	if *interactive && len(commandArgs) != 0 {
		return errors.New("-i reads commands from stdin")
	}

	var packet protocol.Packet
	if !*interactive {
		if len(commandArgs) == 0 {
			printUsage()

			return errors.New("command is required")
		}

		var err error
		packet, err = parseRequest(commandArgs)
		if err != nil {
			return err
		}
	}

	c, err := client.New(*addr, *timeout)
	if err != nil {
		return err
	}
	defer func() {
		_ = c.Close()
	}()

	if *interactive {
		return runSession(c)
	}

	return runCommand(c, packet)
}

const maxBuff = 4 << 20

func runSession(c *client.Client) error {
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(nil, maxBuff)

	for scanner.Scan() {
		args, err := splitCommandLine(scanner.Text())
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)

			continue
		}
		if len(args) == 0 {
			continue
		}
		packet, err := parseRequest(args)
		if err == nil {
			err = runCommand(c, packet)
		}
		if errors.Is(err, net.ErrClosed) || errors.Is(err, client.ErrRequestTimeout) {
			return err
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
		}
	}

	return scanner.Err()
}

func runCommand(c *client.Client, packet protocol.Packet) error {
	resp, err := c.Do(packet)
	if err != nil {
		return err
	}

	return printResponse(packet.Op, resp)
}

func printUsage() {
	//nolint:dupword
	fmt.Fprintln(os.Stderr, `KVDB TCP CLI

Usage:
  kvdb [options] <command> [arguments]
  kvdb [options] -i

Options:
  -addr string       Server address (default 127.0.0.1:9000)
  -timeout duration  Request timeout (default 1s)
  -i                 Read one command per line from stdin on one connection.
                     Use single or double quotes around arguments containing spaces.

Commands:
  ping
  get <key>
  set <key> <value> [ttl_ms]
  setnx <key> <value> [ttl_ms]
  del <key>
  ttl <key>
  expire <key> <ttl_ms>
  keys <regexp>
  batch <command> [, <command> ...]
                     Separate commands with commas. Quote '\,' for a literal trailing comma.
  multi
  exec
  discard
                     Use -i to send transaction commands on the same connection.

Examples:
  kvdb ping
  kvdb set username username
  kvdb get username
  kvdb set session abc 60000
  kvdb batch set x 1, set n 2, get x
  printf 'MULTI\nSET x 10\nGET x\nEXEC\n' | kvdb -i
  kvdb keys "^user"`)
}
