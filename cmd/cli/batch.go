package main

import (
	"fmt"
	"strings"

	"kvdb/internal/protocol"
)

func parseOperations(op protocol.OpCode, args []string) (protocol.Request, error) {
	name := strings.ToLower(op.String())
	commands := splitBatchArgs(args)
	items := make([]protocol.BatchItem, len(commands))
	for i, commandArgs := range commands {
		command, err := parseCommand(commandArgs)
		if err != nil {
			return protocol.Request{}, fmt.Errorf("%s item %d: %w", name, i+1, err)
		}
		commandOp := command.Header.Op
		if commandOp == protocol.OpKeys || (op == protocol.OpTx && commandOp == protocol.OpPing) {
			return protocol.Request{}, fmt.Errorf(
				"%s item %d: %s is not supported in %s", name, i+1, commandOp, op,
			)
		}

		items[i] = protocol.BatchItem{
			Op:    commandOp,
			Key:   command.Key,
			Value: command.Value,
			TTLMs: command.TTLMs,
		}
	}

	return protocol.Request{
		Header:     protocol.Header{Op: op},
		BatchItems: items,
	}, nil
}

// splitBatchArgs treats a trailing comma or a comma on its own as a separator.
func splitBatchArgs(args []string) [][]string {
	var commands [][]string
	var command []string
	for _, arg := range args {
		if literal, escaped := strings.CutSuffix(arg, `\,`); escaped {
			command = append(command, literal+",")

			continue
		}

		value, separator := strings.CutSuffix(arg, ",")
		if value != "" || !separator {
			command = append(command, value)
		}
		if separator {
			commands = append(commands, command)
			command = nil
		}
	}

	return append(commands, command)
}

func printBatchResults(results []protocol.BatchResult) {
	for i, result := range results {
		fmt.Printf("%d) %s ", i+1, result.Op)
		if err := printResponse(protocol.Response{
			Header:  protocol.Header{Op: result.Op},
			Status:  result.Status,
			Value:   result.Value,
			TTLMs:   result.TTLMs,
			Deleted: result.Deleted,
			Message: result.Message,
		}); err != nil {
			fmt.Println(err)
		}
	}
}
