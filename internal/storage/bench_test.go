package storage

import (
	"fmt"
	"testing"
)

func BenchmarkPut(b *testing.B) {
	d, err := Open(b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	val := make([]byte, 100)
	b.SetBytes(int64(len(val) + 16))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := d.Put([]byte(fmt.Sprintf("key-%012d", i)), val); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	d, err := Open(b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	const n = 200000
	for i := 0; i < n; i++ {
		d.Put([]byte(fmt.Sprintf("key-%012d", i)), make([]byte, 100))
	}
	d.Flush()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, err := d.Get([]byte(fmt.Sprintf("key-%012d", (i*7919)%n))); err != nil || !ok {
			b.Fatal("miss", err)
		}
	}
}

func BenchmarkGetMissingBloom(b *testing.B) {
	d, err := Open(b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	for i := 0; i < 200000; i++ {
		d.Put([]byte(fmt.Sprintf("key-%012d", i)), make([]byte, 100))
	}
	d.Flush()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Get([]byte(fmt.Sprintf("absent-%012d", i)))
	}
}
