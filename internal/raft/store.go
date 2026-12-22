package raft

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type hardState struct {
	Term     uint64 `json:"term"`
	VotedFor string `json:"voted_for"`
}

type snapshotMeta struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
}

// logStore persists the Raft log, hard state and latest snapshot.
//
//	state.json     current term and vote
//	log            append-only records: crc32c | len | index | term | data
//	snapshot       latest state machine snapshot
//	snapshot.json  index/term covered by the snapshot
//
// Rewrites (suffix truncation, prefix compaction) go through a temp file and
// an atomic rename.
type logStore struct {
	dir       string
	sync      bool
	f         *os.File
	bw        *bufio.Writer
	snapIndex uint64
	snapTerm  uint64
	snapData  []byte
	entries   []Entry // entries[i].Index == snapIndex+1+i
}

func openLogStore(dir string, sync bool) (*logStore, hardState, error) {
	var hs hardState
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, hs, err
	}
	s := &logStore{dir: dir, sync: sync}
	if data, err := os.ReadFile(filepath.Join(dir, "state.json")); err == nil {
		if err := json.Unmarshal(data, &hs); err != nil {
			return nil, hs, err
		}
	}
	if data, err := os.ReadFile(filepath.Join(dir, "snapshot.json")); err == nil {
		var m snapshotMeta
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, hs, err
		}
		snap, err := os.ReadFile(filepath.Join(dir, "snapshot"))
		if err != nil {
			return nil, hs, err
		}
		s.snapIndex, s.snapTerm, s.snapData = m.Index, m.Term, snap
	}
	if data, err := os.ReadFile(filepath.Join(dir, "log")); err == nil {
		for len(data) >= 8 {
			crc := binary.LittleEndian.Uint32(data)
			n := int(binary.LittleEndian.Uint32(data[4:]))
			if len(data)-8 < n || crc32.Checksum(data[8:8+n], crcTable) != crc {
				break // torn tail
			}
			if n < 16 {
				break
			}
			rec := data[8 : 8+n]
			e := Entry{
				Index: binary.LittleEndian.Uint64(rec),
				Term:  binary.LittleEndian.Uint64(rec[8:]),
				Data:  bytes.Clone(rec[16:]),
			}
			data = data[8+n:]
			if e.Index <= s.snapIndex {
				continue
			}
			if e.Index != s.lastIndex()+1 {
				return nil, hs, fmt.Errorf("raft log gap: have %d, read %d", s.lastIndex(), e.Index)
			}
			s.entries = append(s.entries, e)
		}
	}
	// Rewrite to drop any torn tail and compacted prefix.
	if err := s.rewrite(); err != nil {
		return nil, hs, err
	}
	return s, hs, nil
}

func (s *logStore) saveHardState(hs hardState) error {
	data, _ := json.Marshal(hs)
	return atomicWrite(filepath.Join(s.dir, "state.json"), data, s.sync)
}

func atomicWrite(path string, data []byte, sync bool) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if sync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// encodeRecord frames an entry as crc32c | len | index u64 | term u64 | data.
func encodeRecord(e Entry) ([]byte, error) {
	b := make([]byte, 24, 24+len(e.Data))
	binary.LittleEndian.PutUint64(b[8:], e.Index)
	binary.LittleEndian.PutUint64(b[16:], e.Term)
	b = append(b, e.Data...)
	binary.LittleEndian.PutUint32(b[0:], crc32.Checksum(b[8:], crcTable))
	binary.LittleEndian.PutUint32(b[4:], uint32(len(b)-8))
	return b, nil
}

func (s *logStore) rewrite() error {
	if s.f != nil {
		s.f.Close()
	}
	path := filepath.Join(s.dir, "log")
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	bw := bufio.NewWriter(f)
	for _, e := range s.entries {
		rec, err := encodeRecord(e)
		if err != nil {
			f.Close()
			return err
		}
		bw.Write(rec)
	}
	if err := bw.Flush(); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	s.f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.bw = bufio.NewWriterSize(s.f, 64<<10)
	return nil
}

func (s *logStore) append(entries ...Entry) error {
	for _, e := range entries {
		rec, err := encodeRecord(e)
		if err != nil {
			return err
		}
		if _, err := s.bw.Write(rec); err != nil {
			return err
		}
	}
	if err := s.bw.Flush(); err != nil {
		return err
	}
	if s.sync {
		if err := s.f.Sync(); err != nil {
			return err
		}
	}
	s.entries = append(s.entries, entries...)
	return nil
}

func (s *logStore) lastIndex() uint64 { return s.snapIndex + uint64(len(s.entries)) }

func (s *logStore) lastTerm() uint64 {
	if len(s.entries) == 0 {
		return s.snapTerm
	}
	return s.entries[len(s.entries)-1].Term
}

// term returns the term of the entry at index, or false if it is unknown
// (compacted beyond the snapshot boundary or past the end of the log).
func (s *logStore) term(index uint64) (uint64, bool) {
	if index == s.snapIndex {
		return s.snapTerm, true
	}
	if index < s.snapIndex || index > s.lastIndex() {
		return 0, false
	}
	return s.entries[index-s.snapIndex-1].Term, true
}

func (s *logStore) entry(index uint64) Entry { return s.entries[index-s.snapIndex-1] }

// slice returns a copy of entries in [lo, hi).
func (s *logStore) slice(lo, hi uint64) []Entry {
	if lo > hi || lo <= s.snapIndex {
		return nil
	}
	return append([]Entry(nil), s.entries[lo-s.snapIndex-1:hi-s.snapIndex-1]...)
}

// truncateFrom removes entries with index >= from.
func (s *logStore) truncateFrom(from uint64) error {
	if from <= s.snapIndex || from > s.lastIndex() {
		return nil
	}
	s.entries = s.entries[:from-s.snapIndex-1]
	return s.rewrite()
}

func (s *logStore) saveSnapshot(index, term uint64, data []byte) error {
	if err := atomicWrite(filepath.Join(s.dir, "snapshot"), data, true); err != nil {
		return err
	}
	meta, _ := json.Marshal(snapshotMeta{Index: index, Term: term})
	return atomicWrite(filepath.Join(s.dir, "snapshot.json"), meta, true)
}

// compact records a local snapshot at index and discards the log prefix.
func (s *logStore) compact(index, term uint64, data []byte) error {
	if index <= s.snapIndex {
		return nil
	}
	if err := s.saveSnapshot(index, term, data); err != nil {
		return err
	}
	s.entries = append([]Entry(nil), s.entries[index-s.snapIndex:]...)
	s.snapIndex, s.snapTerm, s.snapData = index, term, data
	return s.rewrite()
}

// installSnapshot replaces the log with a snapshot received from the leader,
// retaining any suffix that is consistent with it.
func (s *logStore) installSnapshot(index, term uint64, data []byte) error {
	if err := s.saveSnapshot(index, term, data); err != nil {
		return err
	}
	if t, ok := s.term(index); ok && t == term && index > s.snapIndex {
		s.entries = append([]Entry(nil), s.entries[index-s.snapIndex:]...)
	} else {
		s.entries = nil
	}
	s.snapIndex, s.snapTerm, s.snapData = index, term, data
	return s.rewrite()
}

func (s *logStore) close() error {
	if s.f == nil {
		return nil
	}
	s.bw.Flush()
	return s.f.Close()
}
