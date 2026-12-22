package ring

import (
	"fmt"
	"testing"
)

func TestBalance(t *testing.T) {
	r := New(256)
	for i := 0; i < 5; i++ {
		r.Add(fmt.Sprintf("node-%d", i))
	}
	counts := map[string]int{}
	const keys = 100000
	for i := 0; i < keys; i++ {
		counts[r.Lookup([]byte(fmt.Sprintf("key-%d", i)))]++
	}
	for m, c := range counts {
		if share := float64(c) / keys; share < 0.15 || share > 0.25 {
			t.Errorf("%s owns %.3f of keys, want ~0.20", m, share)
		}
	}
}

func TestMinimalRemapping(t *testing.T) {
	r := New(256)
	r.Add("a", "b", "c", "d")
	before := map[string]string{}
	const keys = 50000
	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("key-%d", i)
		before[k] = r.Lookup([]byte(k))
	}
	r.Add("e")
	moved := 0
	for k, owner := range before {
		now := r.Lookup([]byte(k))
		if now != owner {
			moved++
			if now != "e" {
				t.Fatalf("key %s moved between existing members", k)
			}
		}
	}
	if frac := float64(moved) / keys; frac > 0.28 {
		t.Fatalf("adding 1 of 5 members moved %.2f of keys, want ~0.20", frac)
	}
}

func TestLookupNPrefersDistinctRegions(t *testing.T) {
	region := map[string]string{"a": "us-east", "b": "us-east", "c": "us-west", "d": "eu-west", "e": "eu-west"}
	r := New(256)
	for m := range region {
		r.Add(m)
	}
	for i := 0; i < 1000; i++ {
		reps := r.LookupN([]byte(fmt.Sprintf("shard-%d", i)), 3, func(m string) string { return region[m] })
		seen := map[string]bool{}
		for _, m := range reps {
			if seen[region[m]] {
				t.Fatalf("replicas %v share a region", reps)
			}
			seen[region[m]] = true
		}
	}
}
