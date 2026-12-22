package storage

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

func smallOpts() Options {
	return Options{
		MemtableSize:        32 << 10,
		L0CompactionTrigger: 2,
		L1MaxBytes:          64 << 10,
		TargetFileSize:      16 << 10,
	}
}

func mustOpen(t *testing.T, dir string, o Options) *DB {
	t.Helper()
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestBasicPutGetDelete(t *testing.T) {
	d := mustOpen(t, t.TempDir(), Options{})
	defer d.Close()
	if err := d.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	v, ok, err := d.Get([]byte("a"))
	if err != nil || !ok || string(v) != "1" {
		t.Fatalf("get a = %q %v %v", v, ok, err)
	}
	d.Delete([]byte("a"))
	if _, ok, _ := d.Get([]byte("a")); ok {
		t.Fatal("expected a deleted")
	}
}

func TestFlushCompactionAndRecovery(t *testing.T) {
	dir := t.TempDir()
	d := mustOpen(t, dir, smallOpts())
	const n = 20000
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("key-%06d", i))
		if err := d.Put(k, bytes.Repeat([]byte{byte(i)}, 20)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i += 3 {
		d.Delete([]byte(fmt.Sprintf("key-%06d", i)))
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	st := d.Stats()
	if st.Flushes == 0 || st.Compactions == 0 {
		t.Fatalf("expected flushes and compactions, got %+v", st)
	}
	check := func(d *DB) {
		for i := 0; i < n; i++ {
			v, ok, err := d.Get([]byte(fmt.Sprintf("key-%06d", i)))
			if err != nil {
				t.Fatal(err)
			}
			if i%3 == 0 {
				if ok {
					t.Fatalf("key %d should be deleted", i)
				}
				continue
			}
			if !ok || !bytes.Equal(v, bytes.Repeat([]byte{byte(i)}, 20)) {
				t.Fatalf("key %d: got %v %v", i, v, ok)
			}
		}
		it := d.NewIterator(nil, nil)
		count := 0
		var prev []byte
		for ; it.Valid(); it.Next() {
			if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
				t.Fatalf("iterator out of order: %q then %q", prev, it.Key())
			}
			prev = bytes.Clone(it.Key())
			count++
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
		if want := n - (n+2)/3; count != want {
			t.Fatalf("iterated %d keys, want %d", count, want)
		}
	}
	check(d)
	// Unflushed writes must survive a restart via the WAL.
	d.Put([]byte("zzz-unflushed"), []byte("x"))
	d.Close()

	d = mustOpen(t, dir, smallOpts())
	defer d.Close()
	if v, ok, _ := d.Get([]byte("zzz-unflushed")); !ok || string(v) != "x" {
		t.Fatal("lost WAL-only write after restart")
	}
	d.Delete([]byte("zzz-unflushed"))
	check(d)
}

func TestTornWALTail(t *testing.T) {
	dir := t.TempDir()
	d := mustOpen(t, dir, Options{})
	d.Put([]byte("k1"), []byte("v1"))
	d.Put([]byte("k2"), []byte("v2"))
	d.Close()
	// Simulate a crash mid-append by appending garbage to the newest log.
	logs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	slices.Sort(logs)
	f, _ := os.OpenFile(logs[len(logs)-1], os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9})
	f.Close()
	d = mustOpen(t, dir, Options{})
	defer d.Close()
	for _, k := range []string{"k1", "k2"} {
		if _, ok, err := d.Get([]byte(k)); !ok || err != nil {
			t.Fatalf("lost %s after torn tail: %v", k, err)
		}
	}
}

func TestBlockCorruptionDetected(t *testing.T) {
	dir := t.TempDir()
	d := mustOpen(t, dir, Options{})
	for i := 0; i < 1000; i++ {
		d.Put([]byte(fmt.Sprintf("k%04d", i)), []byte("value"))
	}
	d.Flush()
	d.Close()
	ssts, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	data, _ := os.ReadFile(ssts[0])
	data[10] ^= 0xff // flip a byte inside the first data block
	os.WriteFile(ssts[0], data, 0o644)
	if d, err := Open(dir, Options{}); err == nil {
		defer d.Close()
		if _, _, err := d.Get([]byte("k0000")); err == nil {
			t.Fatal("expected checksum error")
		}
	}
}

func TestRangeIterator(t *testing.T) {
	d := mustOpen(t, t.TempDir(), smallOpts())
	defer d.Close()
	for i := 0; i < 500; i++ {
		d.Put([]byte(fmt.Sprintf("%03d", i)), []byte("v"))
	}
	d.Flush()
	it := d.NewIterator([]byte("100"), []byte("200"))
	defer it.Close()
	n := 0
	for ; it.Valid(); it.Next() {
		n++
	}
	if n != 100 {
		t.Fatalf("range scan returned %d keys, want 100", n)
	}
}

func TestBloomFalsePositiveRate(t *testing.T) {
	var hashes []uint64
	for i := 0; i < 10000; i++ {
		hashes = append(hashes, bloomHash([]byte(fmt.Sprintf("present-%d", i))))
	}
	f := buildBloom(hashes, 10)
	for _, h := range hashes {
		if !bloomMayContain(f, h) {
			t.Fatal("false negative")
		}
	}
	fp := 0
	for i := 0; i < 10000; i++ {
		if bloomMayContain(f, bloomHash([]byte(fmt.Sprintf("absent-%d", i)))) {
			fp++
		}
	}
	if rate := float64(fp) / 10000; rate > 0.02 {
		t.Fatalf("false positive rate %.4f too high", rate)
	}
}

// TestModelProperty is a property-based test: random operation sequences,
// interleaved with flushes and restarts, must match a plain map.
func TestModelProperty(t *testing.T) {
	for seed := uint64(1); seed <= 5; seed++ {
		r := rand.New(rand.NewPCG(seed, seed))
		dir := t.TempDir()
		d := mustOpen(t, dir, smallOpts())
		model := map[string]string{}
		for op := 0; op < 8000; op++ {
			k := fmt.Sprintf("k%03d", r.IntN(400))
			switch x := r.IntN(100); {
			case x < 60:
				v := fmt.Sprintf("v%d-%d", op, r.IntN(1e6))
				d.Put([]byte(k), []byte(v))
				model[k] = v
			case x < 85:
				d.Delete([]byte(k))
				delete(model, k)
			case x < 99:
				v, ok, err := d.Get([]byte(k))
				mv, mok := model[k]
				if err != nil || ok != mok || (ok && string(v) != mv) {
					t.Fatalf("seed %d op %d: get %s = %q,%v want %q,%v (%v)", seed, op, k, v, ok, mv, mok, err)
				}
			default:
				d.Close()
				d = mustOpen(t, dir, smallOpts())
			}
		}
		var keys []string
		for k := range model {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		it := d.NewIterator(nil, nil)
		i := 0
		for ; it.Valid(); it.Next() {
			if i >= len(keys) || string(it.Key()) != keys[i] || string(it.Value()) != model[keys[i]] {
				t.Fatalf("seed %d: scan mismatch at %d: %q", seed, i, it.Key())
			}
			i++
		}
		it.Close()
		if i != len(keys) {
			t.Fatalf("seed %d: scan returned %d keys, want %d", seed, i, len(keys))
		}
		d.Close()
	}
}

func TestConcurrentReadersAndWriter(t *testing.T) {
	d := mustOpen(t, t.TempDir(), smallOpts())
	defer d.Close()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				it := d.NewIterator(nil, nil)
				var prev []byte
				for ; it.Valid(); it.Next() {
					if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
						t.Error("out of order under concurrency")
					}
					prev = bytes.Clone(it.Key())
				}
				it.Close()
			}
		}()
	}
	for i := 0; i < 20000; i++ {
		d.Put([]byte(fmt.Sprintf("k%05d", i%3000)), []byte(fmt.Sprintf("v%d", i)))
	}
	close(stop)
	wg.Wait()
}

func FuzzBatchDecode(f *testing.F) {
	b := NewBatch()
	b.Put([]byte("k"), []byte("v"))
	b.Delete([]byte("x"))
	f.Add(b.data)
	f.Fuzz(func(t *testing.T, data []byte) {
		decodeBatch(data, func(Kind, []byte, []byte) {}) // must not panic
	})
}
