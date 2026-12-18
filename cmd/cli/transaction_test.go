package main

import (
	"testing"

	"kvdb/internal/protocol"
)

func TestParseTXAllSixSupportedCommandsInOrder(t *testing.T) {
	t.Parallel()
	req, err := parseRequest([]string{
		"tx",
		"get", "k1,",
		"set", "k1", "value,",
		"setnx", "k2", "value2", "100,",
		"del", "k3,",
		"ttl", "k1,",
		"expire", "k2", "200",
	})
	if err != nil {
		t.Fatalf("parseRequest TX: %v", err)
	}
	if req.Header.Op != protocol.OpTx || len(req.BatchItems) != 6 {
		t.Fatalf("request = %#v, want TX with six items", req)
	}
	wantOps := []protocol.OpCode{protocol.OpGet, protocol.OpSet, protocol.OpSetNX, protocol.OpDel, protocol.OpTTL, protocol.OpExpire}
	for i, want := range wantOps {
		if req.BatchItems[i].Op != want {
			t.Errorf("item[%d].Op = %s, want %s", i, req.BatchItems[i].Op, want)
		}
	}
	if string(req.BatchItems[1].Value) != "value" || req.BatchItems[2].TTLMs != 100 || req.BatchItems[5].TTLMs != 200 {
		t.Fatalf("parsed SET/SETNX/EXPIRE arguments are wrong: %#v", req.BatchItems)
	}
}

func TestParseTXRejectsUnsupportedAndMalformedOperations(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"tx"},
		{"tx", "ping"},
		{"tx", "keys", "*"},
		{"tx", "set", "key"},
		{"tx", "expire", "key", "0"},
		{"tx", "set", "key", "value", "-1"},
		{"tx", "unknown", "key"},
		{"tx", "tx", "get", "key"},
	} {
		if _, err := parseRequest(args); err == nil {
			t.Errorf("parseRequest(%q) unexpectedly succeeded", args)
		}
	}
}

func TestBatchParserRetainsPreviousSyntax(t *testing.T) {
	t.Parallel()
	req, err := parseRequest([]string{"batch", "set", "key", "value,", "get", "key"})
	if err != nil {
		t.Fatalf("parseRequest BATCH: %v", err)
	}
	if req.Header.Op != protocol.OpBatch || len(req.BatchItems) != 2 || req.BatchItems[0].Op != protocol.OpSet || req.BatchItems[1].Op != protocol.OpGet {
		t.Fatalf("BATCH parser regression: %#v", req)
	}
}
