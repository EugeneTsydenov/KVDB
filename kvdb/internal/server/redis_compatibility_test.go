//go:build redis_diff && unix

package server

import (
	"slices"
	"strings"
	"testing"
	"time"

	p "kvdb/internal/protocol"
)

func TestRedisCompatibilityStrings(t *testing.T) {
	c := startDifferential(t).compare(t)
	binary := string([]byte{0, 255, '\n', '\r', 'x'})
	key := "bytes\x00\xff"
	for _, tc := range []struct {
		cmd  diffCommand
		want diffResult
	}{
		{diffCommand{op: p.OpPing}, result("pong")},
		{diffCommand{op: p.OpGet, key: key}, result("missing")},
		{diffCommand{op: p.OpSet, key: key, value: ""}, result("ok")},
		{diffCommand{op: p.OpGet, key: key}, val("")},
		{diffCommand{op: p.OpSet, key: key, value: binary}, result("ok")},
		{diffCommand{op: p.OpGet, key: key}, val(binary)},
		{diffCommand{op: p.OpSetNX, key: key, value: "ignored"}, condition(false)},
		{diffCommand{op: p.OpGet, key: key}, val(binary)},
		{diffCommand{op: p.OpDel, key: key}, count(1)},
		{diffCommand{op: p.OpDel, key: key}, count(0)},
		{diffCommand{op: p.OpGet, key: key}, result("missing")},
		{diffCommand{op: p.OpSetNX, key: key, value: "new"}, condition(true)},
		{diffCommand{op: p.OpGet, key: key}, val("new")},
		{diffCommand{op: p.OpSet, key: strings.Repeat("k", 256), value: strings.Repeat("v", 1024)}, result("ok")},
		{diffCommand{op: p.OpGet, key: strings.Repeat("k", 256)}, val(strings.Repeat("v", 1024))},
	} {
		c.equal(tc.cmd, tc.want)
	}
}

func TestRedisCompatibilityTTL(t *testing.T) {
	c := startDifferential(t).compare(t)
	const key = "ttl"
	query := diffCommand{op: p.OpTTL, key: key}
	c.equal(query, ttlResult(-2))
	c.equal(diffCommand{op: p.OpExpire, key: key, ttl: 1000}, condition(false))
	c.equal(diffCommand{op: p.OpSetNX, key: key, value: "first"}, condition(true))
	c.equal(query, ttlResult(-1))
	started := time.Now()
	c.equal(diffCommand{op: p.OpExpire, key: key, ttl: 10000}, condition(true))
	beforeRedis, beforeKV := c.ttlWindow(query, started, 10000)
	beforeRefusal := time.Now()
	c.equal(diffCommand{op: p.OpSetNX, key: key, value: "ignore", ttl: 50000}, condition(false))
	c.equal(diffCommand{op: p.OpSetNX, key: key, value: "also ignore"}, condition(false))
	c.equal(diffCommand{op: p.OpGet, key: key}, val("first"))
	r, k := c.both(query)
	for _, sample := range []struct {
		name   string
		before int64
		after  diffResult
	}{
		{"Redis", beforeRedis, r.result}, {"KVDB", beforeKV, k.result},
	} {
		lower := sample.before - time.Since(beforeRefusal).Milliseconds() - 3
		if sample.after.kind != "ttl" || sample.after.number < lower || sample.after.number > sample.before+2 {
			c.fail("%s SETNX altered TTL: was %d, now %s (lower bound %d)", sample.name, sample.before, sample.after, lower)
		}
	}
	started = time.Now()
	c.equal(diffCommand{op: p.OpExpire, key: key, ttl: 18000}, condition(true))
	c.ttlWindow(query, started, 18000)
	c.equal(diffCommand{op: p.OpSet, key: key, value: "overwritten"}, result("ok"))
	c.equal(query, ttlResult(-1))
	c.equal(diffCommand{op: p.OpGet, key: key}, val("overwritten"))
	const shortTTL = 80
	started = time.Now()
	c.equal(diffCommand{op: p.OpSet, key: key, value: "expires", ttl: shortTTL}, result("ok"))
	awaitDifferentialExpiry(t, c, key, started.Add((shortTTL-3)*time.Millisecond))
	c.equal(query, ttlResult(-2))
	started = time.Now()
	c.equal(diffCommand{op: p.OpSetNX, key: key, value: "revived", ttl: 12000}, condition(true))
	c.ttlWindow(query, started, 12000)
	c.equal(diffCommand{op: p.OpGet, key: key}, val("revived"))
	started = time.Now()
	c.equal(diffCommand{op: p.OpExpire, key: key, ttl: shortTTL}, condition(true))
	awaitDifferentialExpiry(t, c, key, started.Add((shortTTL-3)*time.Millisecond))
	c.equal(query, ttlResult(-2))
}

func (c *comparison) ttlWindow(query diffCommand, started time.Time, want int64) (int64, int64) {
	c.t.Helper()
	r, k := c.both(query)
	// Both writes and reads occurred between started and now. Allow only 2ms
	// beyond that measured window for millisecond conversion/clock granularity.
	lower := want - time.Since(started).Milliseconds() - 2
	for _, item := range []observed{r, k} {
		if item.result.kind != "ttl" || item.result.number <= 0 || item.result.number < lower || item.result.number > want+1 {
			c.fail("expected TTL in measured window [%d,%d], got %s", lower, want+1, item.result)
		}
	}
	return r.result.number, k.result.number
}

func awaitDifferentialExpiry(t *testing.T, c *comparison, key string, earliest time.Time) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(diffTimeout)
	defer timer.Stop()
	get := diffCommand{op: p.OpGet, key: key}
	for {
		r, k := c.both(get)
		if time.Now().Before(earliest) && (r.result.kind == "missing" || k.result.kind == "missing") {
			c.fail("key expired before its configured lifetime")
		}
		if r.result.kind == "missing" && k.result.kind == "missing" {
			return
		}
		if (r.result.kind != "missing" && r.result.kind != "bytes") || (k.result.kind != "missing" && k.result.kind != "bytes") {
			c.fail("unexpected result while waiting for expiration")
		}
		select {
		case <-ticker.C:
		case <-timer.C:
			c.fail("key %q did not expire on both servers", key)
		}
	}
}

func TestRedisCompatibilityKeys(t *testing.T) {
	c := startDifferential(t).compare(t)
	binary := "user:\x00\xff"
	for _, key := range []string{"user:1", "user:2", binary, "unrelated"} {
		c.equal(diffCommand{op: p.OpSet, key: key, value: "live"}, result("ok"))
	}
	c.equal(diffCommand{op: p.OpSet, key: "user:expired", value: "gone", ttl: 40}, result("ok"))
	awaitDifferentialExpiry(t, c, "user:expired", time.Time{})
	glob, regexp := "user:*", "^user:.*$"
	r, k := c.both(diffCommand{op: p.OpKeys, glob: glob, regex: regexp})
	want := []string{binary, "user:1", "user:2"}
	gotRedis, gotKV := keyList(t, r), keyList(t, k)
	slices.Sort(gotRedis)
	if !slices.Equal(gotRedis, want) || !slices.Equal(gotKV, want) {
		c.fail("expected Redis set and sorted KVDB keys %q; got %q and %q", want, gotRedis, gotKV)
	}
}

func keyList(t *testing.T, o observed) []string {
	t.Helper()
	if o.result.kind != "keys" {
		t.Fatalf("expected keys, got %s (%s)", o.result, o.raw)
	}
	keys := make([]string, len(o.result.children))
	for i, item := range o.result.children {
		keys[i] = item.text
	}
	return keys
}

func TestRedisCompatibilityTransactions(t *testing.T) {
	f := startDifferential(t)
	c, observer := f.compare(t), f.compare(t)
	get := diffCommand{op: p.OpGet, key: "tx"}
	multi, exec, discard := diffCommand{op: p.OpMulti}, diffCommand{op: p.OpExec}, diffCommand{op: p.OpDiscard}
	c.equal(exec, result("invalid"))
	c.equal(discard, result("invalid"))
	c.equal(multi, result("ok"))
	c.equal(exec, results())
	c.equal(multi, result("ok"))
	observer.equal(multi, result("ok"))
	c.equal(diffCommand{op: p.OpSet, key: "tx", value: "new"}, result("queued"))
	c.equal(get, result("queued"))
	c.equal(diffCommand{op: p.OpGet, key: "absent"}, result("queued"))
	c.equal(diffCommand{op: p.OpSetNX, key: "tx", value: "wrong"}, result("queued"))
	c.equal(diffCommand{op: p.OpSet, key: "different", value: "after missing result"}, result("queued"))
	observer.equal(get, result("queued"))
	observer.equal(exec, results(result("missing")))
	c.equal(exec, results(result("ok"), val("new"), result("missing"), condition(false), result("ok")))
	observer.equal(get, val("new"))
	observer.equal(diffCommand{op: p.OpGet, key: "different"}, val("after missing result"))
	c.equal(multi, result("ok"))
	c.equal(diffCommand{op: p.OpDel, key: "tx"}, result("queued"))
	c.equal(discard, result("ok"))
	c.equal(get, val("new"))
	c.equal(multi, result("ok"))
	c.equal(diffCommand{op: p.OpDel, key: "tx"}, result("queued"))
	c.equal(diffCommand{op: p.OpGet}, result("invalid"))
	c.equal(get, result("queued"))
	c.equal(exec, result("aborted"))
	c.equal(exec, result("invalid"))
	observer.equal(get, val("new"))

	c.equal(multi, result("ok"))
	c.equal(diffCommand{op: p.OpSet, key: "abandoned", value: "never"}, result("queued"))
	if err := c.redis.(*redisAdapter).conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.kvdb.(*kvAdapter).conn.Close(); err != nil {
		t.Fatal(err)
	}
	fresh := f.compare(t)
	fresh.equal(exec, result("invalid"))
	fresh.equal(diffCommand{op: p.OpGet, key: "abandoned"}, result("missing"))
}

func TestRedisCompatibilityTransactionTTL(t *testing.T) {
	f := startDifferential(t)
	c, observer := f.compare(t), f.compare(t)
	key := "expires-before-exec"
	get := diffCommand{op: p.OpGet, key: key}
	c.equal(diffCommand{op: p.OpSet, key: key, value: "old", ttl: 80}, result("ok"))
	c.equal(diffCommand{op: p.OpMulti}, result("ok"))
	c.equal(get, result("queued"))
	c.equal(diffCommand{op: p.OpTTL, key: key}, result("queued"))
	c.equal(diffCommand{op: p.OpSetNX, key: key, value: "new", ttl: 15000}, result("queued"))
	c.equal(get, result("queued"))
	c.equal(diffCommand{op: p.OpTTL, key: key}, result("queued"))
	awaitDifferentialExpiry(t, observer, key, time.Time{})
	started := time.Now()
	r, k := c.both(diffCommand{op: p.OpExec})
	want := []diffResult{result("missing"), ttlResult(-2), condition(true), val("new")}
	for _, o := range []observed{r, k} {
		if o.result.kind != "array" || len(o.result.children) != 5 || !slices.EqualFunc(o.result.children[:4], want, sameResult) {
			c.fail("EXEC expiration and read-your-writes mismatch, expected %v followed by TTL", want)
		}
		ttl := o.result.children[4]
		if ttl.kind != "ttl" || ttl.number < 15000-time.Since(started).Milliseconds()-2 || ttl.number > 15001 {
			c.fail("incorrect TTL after SETNX inside EXEC: %s", ttl)
		}
	}
	observer.equal(get, val("new"))
}
