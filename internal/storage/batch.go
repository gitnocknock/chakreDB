package storage

import (
	"encoding/binary"
	"errors"
)

// Kind tags an entry as a live value or a deletion tombstone.
type Kind uint8

const (
	KindDelete Kind = 0
	KindPut    Kind = 1
)

// ErrCorruption is returned when on-disk data fails validation.
var ErrCorruption = errors.New("storage: corruption detected")

// Batch is an ordered group of writes applied atomically. Its encoding is
// exactly the WAL record payload, so a batch is logged with a single append.
type Batch struct {
	data  []byte
	count int
}

func NewBatch() *Batch { return &Batch{} }

func (b *Batch) Put(key, value []byte) { b.append(KindPut, key, value) }
func (b *Batch) Delete(key []byte)     { b.append(KindDelete, key, nil) }
func (b *Batch) Len() int              { return b.count }
func (b *Batch) Size() int             { return len(b.data) }
func (b *Batch) Reset()                { b.data, b.count = b.data[:0], 0 }

func (b *Batch) append(k Kind, key, value []byte) {
	b.data = append(b.data, byte(k))
	b.data = binary.AppendUvarint(b.data, uint64(len(key)))
	b.data = append(b.data, key...)
	b.data = binary.AppendUvarint(b.data, uint64(len(value)))
	b.data = append(b.data, value...)
	b.count++
}

// decodeBatch walks an encoded batch. The slices passed to fn alias data.
func decodeBatch(data []byte, fn func(k Kind, key, value []byte)) error {
	for len(data) > 0 {
		k := Kind(data[0])
		if k != KindPut && k != KindDelete {
			return ErrCorruption
		}
		data = data[1:]
		key, rest, err := readLenPrefixed(data)
		if err != nil {
			return err
		}
		value, rest, err := readLenPrefixed(rest)
		if err != nil {
			return err
		}
		fn(k, key, value)
		data = rest
	}
	return nil
}

func readLenPrefixed(b []byte) (field, rest []byte, err error) {
	n, w := binary.Uvarint(b)
	if w <= 0 || uint64(len(b)-w) < n {
		return nil, nil, ErrCorruption
	}
	return b[w : w+int(n)], b[w+int(n):], nil
}
