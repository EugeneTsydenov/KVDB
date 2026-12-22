package main

import (
	"strings"
	"testing"
	"time"
)

func TestBenchmarkConfiguration(t *testing.T) {
	valid := config{addr: "127.0.0.1:9000", clients: 10, requests: 1, readRatio: 80, distribution: "uniform"}
	for _, tc := range []struct {
		name   string
		change func(*config)
		want   string
	}{
		{"default distribution", func(*config) {}, ""},
		{"hotspot", func(c *config) { c.distribution = "hotspot" }, ""},
		{"zero reads", func(c *config) { c.readRatio = 0 }, ""},
		{"only reads", func(c *config) { c.readRatio = 100 }, ""},
		{"negative ratio", func(c *config) { c.readRatio = -1 }, "-read-ratio"},
		{"ratio above 100", func(c *config) { c.readRatio = 101 }, "-read-ratio"},
		{"unknown distribution", func(c *config) { c.distribution = "random" }, "-distribution"},
		{"blank address", func(c *config) { c.addr = " \t" }, "-addr"},
		{"zero clients", func(c *config) { c.clients = 0 }, "-clients"},
		{"negative requests", func(c *config) { c.requests = -1 }, "-requests"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.change(&cfg)
			err := cfg.validate()
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validate = %v, want error for %s", err, tc.want)
			}
		})
	}
}

func TestBenchmarkLatencyPercentile(t *testing.T) {
	values := []time.Duration{time.Nanosecond, 2 * time.Nanosecond, 3 * time.Nanosecond, 100 * time.Nanosecond}
	for _, tc := range []struct {
		rank int
		want time.Duration
	}{{1, 1}, {50, 2}, {51, 3}, {95, 100}, {99, 100}, {100, 100}} {
		if got := percentile(values, tc.rank); got != tc.want {
			t.Errorf("p%d = %v, want %v", tc.rank, got, tc.want)
		}
	}
	if got := percentile(values[:1], 99); got != values[0] {
		t.Fatalf("single sample p99 = %v", got)
	}
}
