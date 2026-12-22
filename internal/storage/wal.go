package storage

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"os"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// wal is an append-only write-ahead log. Each record is
//
//	crc32c(payload) uint32 | len(payload) uint32 | payload
//
// A record is acknowledged only after it has been flushed (and fsynced when
// sync is enabled), so every write visible in the memtable is durable.
type wal struct {
	f    *os.File
	bw   *bufio.Writer
	num  uint64
	sync bool
}

func createWAL(path string, num uint64, sync bool) (*wal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &wal{f: f, bw: bufio.NewWriterSize(f, 64<<10), num: num, sync: sync}, nil
}

func (w *wal) append(payload []byte) error {
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:], crc32.Checksum(payload, crcTable))
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(payload)))
	if _, err := w.bw.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.bw.Write(payload); err != nil {
		return err
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	if w.sync {
		return w.f.Sync()
	}
	return nil
}

func (w *wal) close() error {
	if err := w.bw.Flush(); err != nil {
		w.f.Close()
		return err
	}
	if err := w.f.Sync(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// replayWAL invokes fn for every intact record. A torn or corrupt tail (the
// result of a crash mid-append) ends replay without error: those writes were
// never acknowledged.
func replayWAL(path string, fn func(payload []byte) error) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	for len(data) >= 8 {
		crc := binary.LittleEndian.Uint32(data[0:])
		n := int(binary.LittleEndian.Uint32(data[4:]))
		if len(data)-8 < n {
			break
		}
		payload := data[8 : 8+n]
		if crc32.Checksum(payload, crcTable) != crc {
			break
		}
		if err := fn(payload); err != nil {
			return err
		}
		data = data[8+n:]
	}
	return nil
}
