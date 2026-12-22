//go:build redis_diff && unix

package server

import (
	"slices"
	"strings"
	"testing"

	p "kvdb/internal/protocol"
)

func (c *comparison) differs(cmd diffCommand, redis, kvdb diffResult) {
	c.t.Helper()
	r, k := c.both(cmd)
	if !sameResult(r.result, redis) || !sameResult(k.result, kvdb) {
		c.fail("documented difference expected Redis %s and KVDB %s", redis, kvdb)
	}
	c.t.Logf("documented difference: %s", c.history[len(c.history)-1])
}

func TestRedisCharacterizationZeroExpire(t *testing.T) {
	c := startDifferential(t).compare(t)
	c.equal(diffCommand{op: p.OpSet, key: "zero", value: "keep"}, result("ok"))
	c.differs(diffCommand{op: p.OpExpire, key: "zero"}, condition(true), result("invalid"))
	c.differs(diffCommand{op: p.OpGet, key: "zero"}, result("missing"), val("keep"))
	c.differs(diffCommand{op: p.OpTTL, key: "zero"}, ttlResult(-2), ttlResult(-1))
}

func TestRedisCharacterizationPatternSyntax(t *testing.T) {
	c := startDifferential(t).compare(t)
	for _, key := range []string{"user:1", "user:", "other", "binary\x00\xff"} {
		c.equal(diffCommand{op: p.OpSet, key: key, value: "v"}, result("ok"))
	}
	c.differs(diffCommand{op: p.OpKeys, glob: "^user:.*$", regex: "^user:.*$"}, keysResult(), keysResult(val("user:"), val("user:1")))
	c.differs(diffCommand{op: p.OpKeys, glob: "", regex: ""}, keysResult(), keysResult(val("binary\x00\xff"), val("other"), val("user:"), val("user:1")))
	c.differs(diffCommand{op: p.OpKeys, glob: "[", regex: "["}, keysResult(), result("invalid"))
}

func TestRedisCharacterizationRepeatedMulti(t *testing.T) {
	c := startDifferential(t).compare(t)
	c.equal(diffCommand{op: p.OpMulti}, result("ok"))
	c.equal(diffCommand{op: p.OpSet, key: "nested", value: "redis commits"}, result("queued"))
	c.equal(diffCommand{op: p.OpMulti}, result("invalid"))
	c.differs(diffCommand{op: p.OpExec}, results(result("ok")), result("aborted"))
	c.differs(diffCommand{op: p.OpGet, key: "nested"}, val("redis commits"), result("missing"))
}

func TestRedisCharacterizationTransactionCommandScope(t *testing.T) {
	c := startDifferential(t).compare(t)
	c.equal(diffCommand{op: p.OpSet, key: "existing", value: "v"}, result("ok"))
	c.equal(diffCommand{op: p.OpMulti}, result("ok"))
	c.differs(diffCommand{op: p.OpPing}, result("queued"), result("invalid"))
	c.differs(diffCommand{op: p.OpKeys, glob: "ex*", regex: "^ex"}, result("queued"), result("invalid"))
	c.differs(diffCommand{op: p.OpExec}, results(result("pong"), keysResult(val("existing"))), result("aborted"))
}

func TestRedisCharacterizationLimits(t *testing.T) {
	c := startDifferential(t).compare(t)
	c.differs(diffCommand{op: p.OpSet, key: strings.Repeat("x", 257), value: "v"}, result("ok"), result("too-large"))
	c.differs(diffCommand{op: p.OpSet, key: "big-value", value: strings.Repeat("v", 1025)}, result("ok"), result("too-large"))
	c.differs(diffCommand{op: p.OpGet, key: "big-value"}, val(strings.Repeat("v", 1025)), result("missing"))
	c.equal(diffCommand{op: p.OpMulti}, result("ok"))
	for range 1024 {
		c.equal(diffCommand{op: p.OpSet, key: "queue-limit", value: "v"}, result("queued"))
	}
	c.differs(diffCommand{op: p.OpSet, key: "queue-limit", value: "v"}, result("queued"), result("too-large"))
	r, k := c.both(diffCommand{op: p.OpExec})
	if r.result.kind != "array" || len(r.result.children) != 1025 || !sameResult(k.result, result("aborted")) {
		c.fail("want 1025 Redis results and KVDB EXECABORT")
	}
	for i, item := range r.result.children {
		if !sameResult(item, result("ok")) {
			c.fail("Redis EXEC result %d = %s, expected OK", i, item)
		}
	}
	c.differs(diffCommand{op: p.OpGet, key: "queue-limit"}, val("v"), result("missing"))
}

func TestRedisCharacterizationBatchExtension(t *testing.T) {
	f := startDifferential(t)
	r, k := f.redis(t), f.kvdb(t)
	absent, err := r.call("BATCH")
	if err != nil || absent.kind != '-' || !strings.HasPrefix(absent.text, "ERR unknown command 'BATCH'") {
		t.Fatalf("Redis must have no BATCH command: %s, %v", absent, err)
	}
	t.Logf("KVDB-only BATCH; Redis replied %s. Compare only the sequential effects.", absent)
	batch := []diffCommand{
		{op: p.OpSet, key: "batch", value: "first"},
		{op: p.OpGet, key: "batch"},
		{op: p.OpGet, key: "missing"},
		{op: p.OpDel, key: "batch"},
		{op: p.OpSetNX, key: "batch", value: "new"},
	}
	var seq []diffResult
	var redisRaw []string
	for _, cmd := range batch {
		item, err := r.do(cmd)
		if err != nil {
			t.Fatalf("Redis %s: %s, %v", cmd, item.raw, err)
		}
		seq = append(seq, item.result)
		redisRaw = append(redisRaw, item.raw)
	}
	reply, err := k.do(diffCommand{op: p.OpBatch, batch: batch})
	expected := []diffResult{result("ok"), val("first"), result("missing"), count(1), condition(true)}
	if err != nil || !slices.EqualFunc(seq, expected, sameResult) || !sameResult(reply.result, results(seq...)) {
		t.Fatalf("BATCH %v: Redis sequence %v → %v, KVDB %s → %s (%v); want %v", batch, redisRaw, seq, reply.raw, reply.result, err, expected)
	}
	c := comparison{t: t, redis: r, kvdb: k}
	c.equal(diffCommand{op: p.OpGet, key: "batch"}, val("new"))

	invalid := []diffCommand{{op: p.OpSet, key: "must-not-write", value: "x"}, {op: p.OpGet}}
	got, err := k.do(diffCommand{op: p.OpBatch, batch: invalid})
	if err != nil || !sameResult(got.result, result("invalid")) {
		t.Fatalf("invalid BATCH %v: %+v, %v", invalid, got, err)
	}
	c.equal(diffCommand{op: p.OpGet, key: "must-not-write"}, result("missing"))
}

func TestRedisCharacterizationUnsupportedTypes(t *testing.T) {
	f := startDifferential(t)
	a := f.redis(t)
	// WRONGTYPE is a Redis execution error; KVDB only supports string values.
	// This guard verifies its phase without trying to fabricate a KVDB list.
	for _, cmd := range []struct {
		args []string
		want string
	}{
		{[]string{"LPUSH", "list", "item"}, ":1"},
		{[]string{"MULTI"}, "+\"OK\""},
		{[]string{"SET", "before", "first"}, "+\"QUEUED\""},
		{[]string{"GET", "list"}, "+\"QUEUED\""},
		{[]string{"SET", "after", "last"}, "+\"QUEUED\""},
	} {
		got, err := a.call(cmd.args...)
		if err != nil || got.String() != cmd.want {
			t.Fatalf("Redis %q = %s, %v; want %s", cmd.args, got, err, cmd.want)
		}
	}
	exec, err := a.call("EXEC")
	if err != nil || exec.kind != '*' || len(exec.children) != 3 || exec.children[0].String() != "+\"OK\"" ||
		exec.children[1].kind != '-' || !strings.HasPrefix(exec.children[1].text, "WRONGTYPE ") || exec.children[2].String() != "+\"OK\"" {
		t.Fatalf("expected per-element Redis execution error: %s, %v", exec, err)
	}
	for key, want := range map[string]string{"before": "first", "after": "last"} {
		got, err := a.do(diffCommand{op: p.OpGet, key: key})
		if err != nil || !sameResult(got.result, val(want)) {
			t.Fatalf("GET %s after Redis execution error: %+v, %v", key, got, err)
		}
	}
	t.Logf("Redis-only WRONGTYPE during EXEC: %s; successful writes persisted", exec)
}
