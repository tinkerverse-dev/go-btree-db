package btree

import (
	"encoding/binary"
	"errors"

	"github.com/tinkerverse-dev/go-btree-db/pkg/pager"
)

type nodeKind uint8

const (
	kindLeaf     nodeKind = 1
	kindInternal nodeKind = 2
)

type node struct {
	id       uint32
	kind     nodeKind
	nextLeaf uint32
	keys     []string
	values   []string // populated on leaf
	children []uint32 // populated on internal (len = len(keys) + 1)
}

func (n *node) encodedSize() int {
	size := 9 // kind(1) + count(2) + nextLeaf(4) + reserved(2)
	if n.kind == kindLeaf {
		for i := range n.keys {
			size += 6 + len(n.keys[i]) + len(n.values[i])
		}
	} else {
		size += 4 // leftmost child
		for i := range n.keys {
			size += 6 + len(n.keys[i])
		}
	}
	return size
}

func (n *node) needsSplit() bool {
	return n.encodedSize() > pager.PageSize-128 || len(n.keys) > 32
}

// bestLeafSplit picks 1 <= mid < len(n.keys) minimizing max(leftEncodedSize, rightEncodedSize).
func (n *node) bestLeafSplit() int {
	total := 0
	for i := range n.keys {
		total += 6 + len(n.keys[i]) + len(n.values[i])
	}
	bestMid := len(n.keys) / 2
	if bestMid < 1 {
		bestMid = 1
	}
	bestMax := int(^uint(0) >> 1)
	left := 0
	for i := 1; i < len(n.keys); i++ {
		left += 6 + len(n.keys[i-1]) + len(n.values[i-1])
		right := total - left
		lSize := 9 + left
		rSize := 9 + right
		m := lSize
		if rSize > m {
			m = rSize
		}
		if m < bestMax {
			bestMax = m
			bestMid = i
		}
	}
	return bestMid
}

// bestInternalSplit picks 1 <= mid < len(n.keys) minimizing max(leftEncodedSize, rightEncodedSize)
// when n.keys[mid] is promoted to the parent.
func (n *node) bestInternalSplit() int {
	total := 0
	for i := range n.keys {
		total += 6 + len(n.keys[i])
	}
	bestMid := len(n.keys) / 2
	if bestMid < 1 {
		bestMid = 1
	}
	bestMax := int(^uint(0) >> 1)
	left := 0
	for i := 0; i < len(n.keys); i++ {
		promoted := 6 + len(n.keys[i])
		if i > 0 && i < len(n.keys)-1 {
			right := total - left - promoted
			lSize := 9 + 4 + left
			rSize := 9 + 4 + right
			m := lSize
			if rSize > m {
				m = rSize
			}
			if m < bestMax {
				bestMax = m
				bestMid = i
			}
		}
		left += promoted
	}
	return bestMid
}

func (n *node) encode() ([]byte, error) {
	if n.encodedSize() > pager.PageSize {
		return nil, errors.New("btree node exceeds 4KB page limit")
	}
	buf := make([]byte, pager.PageSize)
	buf[0] = byte(n.kind)
	binary.LittleEndian.PutUint16(buf[1:3], uint16(len(n.keys)))
	binary.LittleEndian.PutUint32(buf[3:7], n.nextLeaf)
	pos := 9

	if n.kind == kindLeaf {
		for i, k := range n.keys {
			v := n.values[i]
			binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(k)))
			binary.LittleEndian.PutUint32(buf[pos+2:pos+6], uint32(len(v)))
			pos += 6
			copy(buf[pos:], k)
			pos += len(k)
			copy(buf[pos:], v)
			pos += len(v)
		}
	} else {
		binary.LittleEndian.PutUint32(buf[pos:pos+4], n.children[0])
		pos += 4
		for i, k := range n.keys {
			binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(k)))
			binary.LittleEndian.PutUint32(buf[pos+2:pos+6], n.children[i+1])
			pos += 6
			copy(buf[pos:], k)
			pos += len(k)
		}
	}
	return buf, nil
}

func decodeNode(id uint32, buf []byte) (*node, error) {
	if len(buf) != pager.PageSize {
		return nil, errors.New("invalid page buffer size")
	}
	kind := nodeKind(buf[0])
	count := int(binary.LittleEndian.Uint16(buf[1:3]))
	nextLeaf := binary.LittleEndian.Uint32(buf[3:7])
	pos := 9

	n := &node{
		id:       id,
		kind:     kind,
		nextLeaf: nextLeaf,
		keys:     make([]string, 0, count),
	}

	if kind == kindLeaf {
		n.values = make([]string, 0, count)
		for i := 0; i < count; i++ {
			if pos+6 > len(buf) {
				return nil, errors.New("corrupt leaf node: truncated record header")
			}
			klen := int(binary.LittleEndian.Uint16(buf[pos : pos+2]))
			vlen := int(binary.LittleEndian.Uint32(buf[pos+2 : pos+6]))
			pos += 6
			if klen < 0 || vlen < 0 || uint64(pos)+uint64(klen) > uint64(len(buf)) || uint64(pos)+uint64(klen)+uint64(vlen) > uint64(len(buf)) {
				return nil, errors.New("corrupt leaf node: record payload exceeds page bounds")
			}
			n.keys = append(n.keys, string(buf[pos:pos+klen]))
			pos += klen
			n.values = append(n.values, string(buf[pos:pos+vlen]))
			pos += vlen
		}
	} else if kind == kindInternal {
		if pos+4 > len(buf) {
			return nil, errors.New("corrupt internal node: missing leftmost child")
		}
		n.children = make([]uint32, 0, count+1)
		n.children = append(n.children, binary.LittleEndian.Uint32(buf[pos:pos+4]))
		pos += 4
		for i := 0; i < count; i++ {
			if pos+6 > len(buf) {
				return nil, errors.New("corrupt internal node: truncated entry header")
			}
			klen := int(binary.LittleEndian.Uint16(buf[pos : pos+2]))
			childID := binary.LittleEndian.Uint32(buf[pos+2 : pos+6])
			pos += 6
			if klen < 0 || pos+klen > len(buf) {
				return nil, errors.New("corrupt internal node: key exceeds page bounds")
			}
			n.keys = append(n.keys, string(buf[pos:pos+klen]))
			pos += klen
			n.children = append(n.children, childID)
		}
	} else {
		return nil, errors.New("corrupt btree node kind")
	}
	return n, nil
}
