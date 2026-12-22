//go:build redis_diff && unix

package server

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"kvdb/internal/client"
	p "kvdb/internal/protocol"
)

type diffCommand struct {
	op          p.OpCode
	key, value  string
	ttl         uint64
	glob, regex string
	batch       []diffCommand
}

func (c diffCommand) String() string {
	if c.op == p.OpBatch {
		return fmt.Sprintf("BATCH %v", c.batch)
	}
	if c.op == p.OpKeys {
		return fmt.Sprintf("KEYS glob=%q regexp=%q", c.glob, c.regex)
	}
	return fmt.Sprintf("%s key=%q value=%q ttl=%d", c.op, c.key, c.value, c.ttl)
}

type diffResult struct {
	kind, text string
	number     int64
	children   []diffResult
}

func (r diffResult) String() string {
	switch r.kind {
	case "bytes", "error":
		return fmt.Sprintf("%s(%q)", r.kind, r.text)
	case "count", "ttl":
		return fmt.Sprintf("%s(%d)", r.kind, r.number)
	case "array", "keys":
		return fmt.Sprintf("%s%v", r.kind, r.children)
	default:
		return r.kind
	}
}

func sameResult(a, b diffResult) bool {
	return a.kind == b.kind && a.text == b.text && a.number == b.number && slices.EqualFunc(a.children, b.children, sameResult)
}

func result(kind string) diffResult             { return diffResult{kind: kind} }
func val(s string) diffResult                   { return diffResult{kind: "bytes", text: s} }
func count(n int64) diffResult                  { return diffResult{kind: "count", number: n} }
func ttlResult(n int64) diffResult              { return diffResult{kind: "ttl", number: n} }
func results(items ...diffResult) diffResult    { return diffResult{kind: "array", children: items} }
func keysResult(items ...diffResult) diffResult { return diffResult{kind: "keys", children: items} }

type observed struct {
	result diffResult
	raw    string
}
type diffAdapter interface {
	do(diffCommand) (observed, error)
}

func redisArgs(c diffCommand) ([]string, error) {
	ttl := strconv.FormatUint(c.ttl, 10)
	switch c.op {
	case p.OpGet:
		if c.key == "" {
			return []string{"GET"}, nil
		} // Deliberate queueing error common to both interfaces.
		return []string{"GET", c.key}, nil
	case p.OpSet, p.OpSetNX:
		if c.op == p.OpSetNX && c.ttl == 0 {
			return []string{"SETNX", c.key, c.value}, nil
		}
		args := []string{"SET", c.key, c.value}
		if c.op == p.OpSetNX {
			args = append(args, "NX")
		}
		if c.ttl > 0 {
			args = append(args, "PX", ttl)
		}
		return args, nil
	case p.OpDel:
		return []string{"DEL", c.key}, nil
	case p.OpTTL:
		return []string{"PTTL", c.key}, nil
	case p.OpExpire:
		return []string{"PEXPIRE", c.key, ttl}, nil
	case p.OpKeys:
		return []string{"KEYS", c.glob}, nil
	case p.OpPing, p.OpMulti, p.OpExec, p.OpDiscard:
		return []string{c.op.String()}, nil
	default:
		return nil, fmt.Errorf("no Redis mapping for %s", c.op)
	}
}

func (a *redisAdapter) do(c diffCommand) (observed, error) {
	args, err := redisArgs(c)
	if err != nil {
		return observed{}, err
	}
	r, err := a.call(args...)
	if err != nil {
		return observed{}, err
	}
	obs := observed{raw: r.String()}
	queue := a.queue
	switch {
	case c.op == p.OpMulti && r.kind == '+' && r.text == "OK":
		a.queue = nil
	case c.op == p.OpExec || (c.op == p.OpDiscard && r.kind == '+' && r.text == "OK"):
		a.queue = nil
	case r.kind == '+' && r.text == "QUEUED":
		a.queue = append(a.queue, c)
	}
	if c.op == p.OpExec && r.kind == '*' {
		if len(r.children) != len(queue) {
			return obs, fmt.Errorf("Redis EXEC result count %d, queued %d", len(r.children), len(queue))
		}
		items := make([]diffResult, len(queue))
		for i, q := range queue {
			item, err := redisResult(q, r.children[i])
			if err != nil {
				return obs, fmt.Errorf("EXEC element %d (%s): %w", i, q.op, err)
			}
			items[i] = item
		}
		obs.result = results(items...)
		return obs, nil
	}
	obs.result, err = redisResult(c, r)
	return obs, err
}

func redisResult(c diffCommand, r respReply) (diffResult, error) {
	if r.kind == '-' {
		switch {
		case c.op == p.OpExec && strings.HasPrefix(r.text, "EXECABORT "):
			return result("aborted"), nil
		case (c.op == p.OpExec && r.text == "ERR EXEC without MULTI") ||
			(c.op == p.OpDiscard && r.text == "ERR DISCARD without MULTI") ||
			(c.op == p.OpMulti && r.text == "ERR MULTI calls can not be nested") ||
			(c.op == p.OpGet && c.key == "" && r.text == "ERR wrong number of arguments for 'get' command"):
			return result("invalid"), nil
		default:
			return diffResult{kind: "error", text: r.text}, nil
		}
	}
	if r.kind == '+' && r.text == "QUEUED" {
		return result("queued"), nil
	}
	switch c.op {
	case p.OpPing:
		if r.kind == '+' && r.text == "PONG" {
			return result("pong"), nil
		}
	case p.OpSet, p.OpMulti, p.OpDiscard:
		if r.kind == '+' && r.text == "OK" {
			return result("ok"), nil
		}
	case p.OpGet:
		if r.kind == '$' {
			return val(r.text), nil
		}
		if r.kind == '_' && r.text == "$" {
			return result("missing"), nil
		}
	case p.OpSetNX:
		if c.ttl == 0 && r.kind == ':' && (r.number == 0 || r.number == 1) {
			return condition(r.number == 1), nil
		}
		if c.ttl > 0 && r.kind == '+' && r.text == "OK" {
			return condition(true), nil
		}
		if c.ttl > 0 && r.kind == '_' && r.text == "$" {
			return condition(false), nil
		}
	case p.OpDel:
		if r.kind == ':' && (r.number == 0 || r.number == 1) {
			return count(r.number), nil
		}
	case p.OpTTL:
		if r.kind == ':' && r.number >= -2 {
			return ttlResult(r.number), nil
		}
	case p.OpExpire:
		if r.kind == ':' && (r.number == 0 || r.number == 1) {
			return condition(r.number == 1), nil
		}
	case p.OpKeys:
		if r.kind == '*' {
			keys := make([]diffResult, len(r.children))
			for i, item := range r.children {
				if item.kind != '$' {
					return diffResult{}, fmt.Errorf("KEYS returned non-bulk item %s", item)
				}
				keys[i] = val(item.text)
			}
			return keysResult(keys...), nil
		}
	}
	return diffResult{}, fmt.Errorf("%s unexpected Redis response %s", c.op, r)
}

func condition(yes bool) diffResult {
	if yes {
		return result("applied")
	}
	return result("unchanged")
}

type kvAdapter struct {
	conn  *client.Client
	queue []diffCommand
}

func (a *kvAdapter) do(c diffCommand) (observed, error) {
	req := p.Request{Key: []byte(c.key), Value: []byte(c.value), TTLMs: c.ttl, Pattern: c.regex}
	for _, item := range c.batch {
		req.BatchItems = append(req.BatchItems, p.BatchItem{Op: item.op, Key: []byte(item.key), Value: []byte(item.value), TTLMs: item.ttl})
	}
	r, err := a.conn.Do(p.Packet{Op: c.op, Request: &req})
	if err != nil {
		return observed{}, err
	}
	obs := observed{raw: fmt.Sprintf("%+v", r)}
	switch {
	case r.Status == p.StatusQueued:
		a.queue = append(a.queue, c)
	case c.op == p.OpDiscard && r.Status == p.StatusOK:
		a.queue = nil
	case c.op == p.OpExec || c.op == p.OpBatch:
		queue := c.batch
		if c.op == p.OpExec {
			queue, a.queue = a.queue, nil
		}
		if r.Status != p.StatusOK {
			break
		}
		if len(r.BatchResults) != len(queue) {
			return obs, fmt.Errorf("KVDB %s result count %d, expected %d", c.op, len(r.BatchResults), len(queue))
		}
		items := make([]diffResult, len(queue))
		for i, item := range r.BatchResults {
			if item.Op != queue[i].op {
				return obs, fmt.Errorf("%s element %d is %s, expected %s", c.op, i, item.Op, queue[i].op)
			}
			itemResult, err := kvResult(item.Op, p.Response{Status: item.Status, Value: item.Value, TTLMs: item.TTLMs, Deleted: item.Deleted, Message: item.Message})
			if err != nil {
				return obs, fmt.Errorf("%s element %d: %w", c.op, i, err)
			}
			items[i] = itemResult
		}
		obs.result = results(items...)
		return obs, nil
	}
	obs.result, err = kvResult(c.op, r)
	return obs, err
}

func kvResult(op p.OpCode, r p.Response) (diffResult, error) {
	switch r.Status {
	case p.StatusQueued:
		return result("queued"), nil
	case p.StatusExecAbort:
		if op == p.OpExec {
			return result("aborted"), nil
		}
	case p.StatusInvalidArgument:
		return result("invalid"), nil
	case p.StatusTooLarge:
		return result("too-large"), nil
	case p.StatusNotSet:
		if op == p.OpSetNX {
			return condition(false), nil
		}
	case p.StatusNotFound:
		switch op {
		case p.OpGet:
			return result("missing"), nil
		case p.OpTTL:
			return ttlResult(-2), nil
		case p.OpExpire:
			return condition(false), nil
		}
	case p.StatusOK:
		switch op {
		case p.OpPing:
			return result("pong"), nil
		case p.OpSet, p.OpMulti, p.OpDiscard:
			return result("ok"), nil
		case p.OpGet:
			return val(string(r.Value)), nil
		case p.OpDel:
			if r.Deleted <= 1 {
				return count(int64(r.Deleted)), nil
			}
		case p.OpTTL:
			if r.TTLMs >= -1 {
				return ttlResult(r.TTLMs), nil
			}
		case p.OpSetNX, p.OpExpire:
			return condition(true), nil
		case p.OpKeys:
			keys := make([]diffResult, len(r.Keys))
			for i, key := range r.Keys {
				keys[i] = val(string(key))
			}
			return keysResult(keys...), nil
		}
	}
	return diffResult{}, fmt.Errorf("unexpected KVDB response for %s: %+v", op, r)
}
