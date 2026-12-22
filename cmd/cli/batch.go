package main

import (
	"fmt"
	"strings"

	"kvdb/internal/protocol"
)

func parseBatch(args []string) (protocol.Packet, error) {
	commands := splitBatchArgs(args)
	items := make([]protocol.BatchItem, len(commands))
	for i, commandArgs := range commands {
		command, err := parseCommand(commandArgs)
		if err != nil {
			return protocol.Packet{}, fmt.Errorf("batch item %d: %w", i+1, err)
		}
		switch command.Op {
		case protocol.OpKeys, protocol.OpPing, protocol.OpMulti, protocol.OpExec, protocol.OpDiscard:
			return protocol.Packet{},
				fmt.Errorf("batch item %d: %s is not supported in BATCH", i+1, command.Op)
		}

		items[i] = protocol.BatchItem{
			Op:    command.Op,
			Key:   command.Request.Key,
			Value: command.Request.Value,
			TTLMs: command.Request.TTLMs,
		}
	}

	return protocol.Packet{
		Op:      protocol.OpBatch,
		Request: &protocol.Request{BatchItems: items},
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

func printBatchResults(results []protocol.BatchResult, showOp bool) {
	for i, result := range results {
		fmt.Printf("%d) ", i+1)
		if showOp {
			fmt.Printf("%s ", result.Op)
		}
		if err := printResponse(result.Op, protocol.Response{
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
