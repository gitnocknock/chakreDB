// Package ring implements consistent hashing with virtual nodes.
//
// Each member is placed on a 64-bit hash ring at many pseudo-random points
// (virtual nodes), which evens out load and means adding or removing a member
// only remaps ~1/N of the keyspace.
package ring

import (
	"hash/fnv"
	"slices"
	"sort"
	"strconv"
)

type point struct {
	hash   uint64
	member string
}

type Ring struct {
	vnodes  int
	points  []point
	members []string
}

func New(vnodes int) *Ring {
	if vnodes <= 0 {
		vnodes = 256
	}
	return &Ring{vnodes: vnodes}
}

// Hash is the ring's hash function (FNV-1a with a splitmix64 finalizer).
func Hash(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	x := h.Sum64()
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func (r *Ring) Add(members ...string) {
	for _, m := range members {
		if slices.Contains(r.members, m) {
			continue
		}
		r.members = append(r.members, m)
		for i := 0; i < r.vnodes; i++ {
			r.points = append(r.points, point{hash: Hash([]byte(m + "#" + strconv.Itoa(i))), member: m})
		}
	}
	sort.Slice(r.points, func(i, j int) bool {
		if r.points[i].hash != r.points[j].hash {
			return r.points[i].hash < r.points[j].hash
		}
		return r.points[i].member < r.points[j].member
	})
}

func (r *Ring) Remove(member string) {
	r.members = slices.DeleteFunc(r.members, func(m string) bool { return m == member })
	r.points = slices.DeleteFunc(r.points, func(p point) bool { return p.member == member })
}

func (r *Ring) Members() []string { return slices.Clone(r.members) }

func (r *Ring) search(h uint64) int {
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	if i == len(r.points) {
		i = 0
	}
	return i
}

// Lookup returns the member owning key.
func (r *Ring) Lookup(key []byte) string {
	if len(r.points) == 0 {
		return ""
	}
	return r.points[r.search(Hash(key))].member
}

// LookupN walks clockwise from key and returns up to n distinct members.
// When groupOf is non-nil, members from distinct groups (e.g. regions) are
// preferred first, so replicas spread across failure domains.
func (r *Ring) LookupN(key []byte, n int, groupOf func(string) string) []string {
	if len(r.points) == 0 {
		return nil
	}
	n = min(n, len(r.members))
	start := r.search(Hash(key))
	var out []string
	usedGroup := map[string]bool{}
	for pass := 0; pass < 2 && len(out) < n; pass++ {
		for i := 0; i < len(r.points) && len(out) < n; i++ {
			m := r.points[(start+i)%len(r.points)].member
			if slices.Contains(out, m) {
				continue
			}
			if pass == 0 && groupOf != nil {
				g := groupOf(m)
				if usedGroup[g] {
					continue
				}
				usedGroup[g] = true
			}
			out = append(out, m)
		}
	}
	return out
}
