package devinbridge

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf16"

	log "github.com/sirupsen/logrus"
)

const (
	levelDBFooterSize  = 48
	levelDBWALBlock    = 32768
	levelDBWALHeader   = 7
	maxLevelDBFileSize = 64 << 20
	maxSnappyBlockSize = 16 << 20

	levelDBTypeDeletion = 0x00
	levelDBTypeValue    = 0x01
)

var levelDBMagic = []byte{0x57, 0xfb, 0x80, 0x8b, 0x24, 0x75, 0x47, 0xdb}

// expandHome resolves a leading ~/ against the current user's home directory.
func expandHome(path string) string {
	p := strings.TrimSpace(path)
	if p == "" {
		return ""
	}
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, errHome := os.UserHomeDir(); errHome == nil && home != "" {
			if p == "~" {
				return home
			}
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

type localStorageRecord struct {
	seq     uint64
	valType byte
	value   []byte
	fromLog bool
}

func localStorageTargetKeys(appHost string) [][]byte {
	keys := [][]byte{[]byte("_https://app.devin.ai\x00\x01auth1_session")}
	host := strings.TrimSpace(appHost)
	if host != "" && !strings.EqualFold(host, "app.devin.ai") {
		keys = append(keys, []byte("_https://"+host+"\x00\x01auth1_session"))
	}
	return keys
}

func matchesTargetKey(userKey []byte, targets [][]byte) bool {
	for _, t := range targets {
		if bytes.Equal(userKey, t) {
			return true
		}
	}
	return false
}

// fetchTokenFromLocalStorage reads auth1_session for app.devin.ai (or appHost)
// from a Chromium/Helium Local Storage leveldb directory without opening or
// locking the database. It parses LevelDB WAL write batches (.log) and SSTable
// key-value entries (.ldb) for the exact origin key, selects the record with
// the highest 56-bit sequence number, and honors deletion tombstones (0x00).
func fetchTokenFromLocalStorage(dir, appHost string) (string, error) {
	dir = expandHome(dir)
	if dir == "" {
		return "", errors.New("local-storage-dir is empty")
	}
	entries, errRead := os.ReadDir(dir)
	if errRead != nil {
		return "", fmt.Errorf("local-storage: read dir %s: %w", dir, errRead)
	}
	type fileInfo struct {
		path  string
		isLog bool
		name  string
	}
	var files []fileInfo
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		isLog := strings.HasSuffix(name, ".log")
		isLDB := strings.HasSuffix(name, ".ldb")
		if !isLog && !isLDB {
			continue
		}
		info, errInfo := e.Info()
		if errInfo != nil || info.Size() == 0 || info.Size() > maxLevelDBFileSize {
			continue
		}
		files = append(files, fileInfo{
			path:  filepath.Join(dir, name),
			isLog: isLog,
			name:  name,
		})
	}
	if len(files) == 0 {
		return "", fmt.Errorf("local-storage: no .ldb or .log files in %s", dir)
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].isLog != files[j].isLog {
			return !files[i].isLog // process .ldb first, then .log
		}
		return files[i].name < files[j].name
	})

	targets := localStorageTargetKeys(appHost)
	var best localStorageRecord
	hasBest := false
	consider := func(rec localStorageRecord) {
		if !hasBest || rec.seq > best.seq || (rec.seq == best.seq && rec.fromLog && !best.fromLog) {
			best = rec
			hasBest = true
		}
	}

	for _, f := range files {
		raw, errFile := os.ReadFile(f.path)
		if errFile != nil {
			continue
		}
		scanLocalStorageFile(f.name, raw, f.isLog, targets, consider)
	}
	if !hasBest {
		return "", errors.New("local-storage: no auth1_session for app.devin.ai found in browser storage")
	}
	if best.valType == levelDBTypeDeletion {
		return "", errors.New("local-storage: auth1_session for app.devin.ai was deleted (logged out)")
	}
	tok := decodeLocalStorageAuth1(best.value)
	if tok == "" {
		return "", errors.New("local-storage: auth1_session value is not a valid auth1_ token")
	}
	return tok, nil
}

func scanLocalStorageFile(filename string, raw []byte, isLog bool, targets [][]byte, consider func(localStorageRecord)) {
	defer func() {
		if r := recover(); r != nil {
			log.WithField("file", filename).Warnf("devin bridge: recovered panic scanning local-storage file: %v", r)
		}
	}()
	if isLog {
		scanWALRecords(raw, targets, consider)
		return
	}
	scanSSTableRecords(raw, targets, consider)
}

// scanWALRecords parses LevelDB WAL 32 KiB log blocks and WriteBatch records.
func scanWALRecords(raw []byte, targets [][]byte, emit func(localStorageRecord)) {
	var frag bytes.Buffer
	inFrag := false
	for blockStart := 0; blockStart < len(raw); blockStart += levelDBWALBlock {
		blockEnd := blockStart + levelDBWALBlock
		if blockEnd > len(raw) {
			blockEnd = len(raw)
		}
		p := blockStart
		for p+levelDBWALHeader <= blockEnd {
			// Bytes 0..3 are masked CRC32; 4..5 are little-endian length; 6 is type.
			length := int(binary.LittleEndian.Uint16(raw[p+4 : p+6]))
			recType := raw[p+6]
			p += levelDBWALHeader
			if recType == 0 && length == 0 {
				// Zero-padded trailer at end of block.
				break
			}
			if p+length > blockEnd {
				// Corrupted or truncated record; abandon this block.
				inFrag = false
				frag.Reset()
				break
			}
			payload := raw[p : p+length]
			p += length
			switch recType {
			case 1: // Full
				inFrag = false
				frag.Reset()
				parseWriteBatch(payload, targets, emit)
			case 2: // First
				frag.Reset()
				frag.Write(payload)
				inFrag = true
			case 3: // Middle
				if inFrag {
					frag.Write(payload)
				}
			case 4: // Last
				if inFrag {
					frag.Write(payload)
					parseWriteBatch(frag.Bytes(), targets, emit)
					inFrag = false
					frag.Reset()
				}
			default:
				inFrag = false
				frag.Reset()
			}
		}
	}
}

// parseWriteBatch parses a LevelDB WriteBatch: 8-byte base sequence, 4-byte
// count, followed by Put (0x01) and Delete (0x00) entries.
func parseWriteBatch(batch []byte, targets [][]byte, emit func(localStorageRecord)) {
	if len(batch) < 12 {
		return
	}
	baseSeq := binary.LittleEndian.Uint64(batch[0:8])
	count := binary.LittleEndian.Uint32(batch[8:12])
	p := 12
	for i := uint32(0); i < count && p < len(batch); i++ {
		valType := batch[p]
		p++
		keyLen, next := readUvarint(batch, p)
		if next == p || keyLen > uint64(len(batch)-next) {
			return
		}
		p = next
		key := batch[p : p+int(keyLen)]
		p += int(keyLen)
		var val []byte
		switch valType {
		case levelDBTypeValue:
			valLen, nextVal := readUvarint(batch, p)
			if nextVal == p || valLen > uint64(len(batch)-nextVal) {
				return
			}
			p = nextVal
			val = batch[p : p+int(valLen)]
			p += int(valLen)
		case levelDBTypeDeletion:
		default:
			return
		}
		if matchesTargetKey(key, targets) {
			var valCopy []byte
			if len(val) > 0 {
				valCopy = append([]byte(nil), val...)
			}
			emit(localStorageRecord{
				seq:     (baseSeq + uint64(i)) & ((uint64(1) << 56) - 1),
				valType: valType,
				value:   valCopy,
				fromLog: true,
			})
		}
	}
}

// scanSSTableRecords parses a LevelDB SSTable (.ldb) index and matching data
// blocks for exact internal keys matching targets.
func scanSSTableRecords(raw []byte, targets [][]byte, emit func(localStorageRecord)) {
	if len(raw) < levelDBFooterSize || !bytes.Equal(raw[len(raw)-8:], levelDBMagic) {
		return
	}
	fp := len(raw) - levelDBFooterSize
	// Skip metaindex handle (offset, size).
	_, nextMetaOff := readUvarint(raw, fp)
	if nextMetaOff == fp {
		return
	}
	_, nextMetaSz := readUvarint(raw, nextMetaOff)
	if nextMetaSz == nextMetaOff {
		return
	}
	idxOff, nextIdxOff := readUvarint(raw, nextMetaSz)
	if nextIdxOff == nextMetaSz {
		return
	}
	idxSz, nextIdxSz := readUvarint(raw, nextIdxOff)
	if nextIdxSz == nextIdxOff {
		return
	}
	if idxOff >= uint64(len(raw)) || idxSz >= uint64(len(raw))-idxOff {
		return
	}
	idxBlock, ok := readLevelDBBlock(raw, idxOff, idxSz)
	if !ok {
		return
	}
	scanIndexForTargets(raw, idxBlock, targets, emit)
}

func readLevelDBBlock(raw []byte, off, sz uint64) ([]byte, bool) {
	if off >= uint64(len(raw)) || sz >= uint64(len(raw))-off {
		return nil, false
	}
	blk := raw[off : off+sz]
	compType := raw[off+sz]
	switch compType {
	case 0:
		return blk, true
	case 1:
		dec, errDec := snappyDecompress(blk)
		if errDec != nil {
			return nil, false
		}
		return dec, true
	default:
		return nil, false
	}
}

func scanIndexForTargets(raw, idxBlock []byte, targets [][]byte, emit func(localStorageRecord)) {
	type indexEntry struct {
		userKey []byte
		off     uint64
		sz      uint64
	}
	var entries []indexEntry
	iterLevelDBBlock(idxBlock, func(key, val []byte) bool {
		uKey := key
		if len(key) >= 8 {
			uKey = key[:len(key)-8]
		}
		boff, vp := readUvarint(val, 0)
		if vp == 0 {
			return true
		}
		bsz, vp2 := readUvarint(val, vp)
		if vp2 == vp {
			return true
		}
		if boff >= uint64(len(raw)) || bsz >= uint64(len(raw))-boff {
			return true
		}
		entries = append(entries, indexEntry{
			userKey: append([]byte(nil), uKey...),
			off:     boff,
			sz:      bsz,
		})
		return true
	})
	if len(entries) == 0 {
		return
	}
	// Each index entry's key is >= the last key in its data block.
	// For each target key, find the first block whose index key >= target and
	// scan it (plus any immediately following blocks if the index key equals target).
	visited := make(map[uint64]struct{})
	for _, target := range targets {
		for i := 0; i < len(entries); i++ {
			cmp := bytes.Compare(entries[i].userKey, target)
			if cmp < 0 {
				continue
			}
			if _, seen := visited[entries[i].off]; !seen {
				visited[entries[i].off] = struct{}{}
				if blk, ok := readLevelDBBlock(raw, entries[i].off, entries[i].sz); ok {
					scanDataBlockForTargets(blk, targets, emit)
				}
			}
			if cmp > 0 {
				break
			}
		}
	}
}

func scanDataBlockForTargets(blk []byte, targets [][]byte, emit func(localStorageRecord)) {
	iterLevelDBBlock(blk, func(key, val []byte) bool {
		if len(key) < 8 {
			return true
		}
		userKey := key[:len(key)-8]
		if !matchesTargetKey(userKey, targets) {
			return true
		}
		trailer := binary.LittleEndian.Uint64(key[len(key)-8:])
		valType := byte(trailer & 0xff)
		seq := trailer >> 8
		if valType != levelDBTypeValue && valType != levelDBTypeDeletion {
			return true
		}
		var valCopy []byte
		if valType == levelDBTypeValue && len(val) > 0 {
			valCopy = append([]byte(nil), val...)
		}
		emit(localStorageRecord{
			seq:     seq,
			valType: valType,
			value:   valCopy,
			fromLog: false,
		})
		return true
	})
}

func iterLevelDBBlock(blk []byte, fn func(key, val []byte) bool) {
	if len(blk) < 4 {
		return
	}
	nRestarts := binary.LittleEndian.Uint32(blk[len(blk)-4:])
	if uint64(nRestarts)*4+4 >= uint64(len(blk)) {
		return
	}
	limit := len(blk) - 4 - int(nRestarts)*4
	p := 0
	var key []byte
	for p < limit {
		shared, next := readUvarint(blk, p)
		if next == p {
			break
		}
		p = next
		unshared, next := readUvarint(blk, p)
		if next == p {
			break
		}
		p = next
		valLen, next := readUvarint(blk, p)
		if next == p {
			break
		}
		p = next
		if p > limit {
			break
		}
		rem := uint64(limit - p)
		if shared > uint64(len(key)) || unshared > rem || valLen > rem-unshared {
			break
		}
		s, u, v := int(shared), int(unshared), int(valLen)
		key = append(key[:s], blk[p:p+u]...)
		p += u
		val := blk[p : p+v]
		p += v
		if !fn(key, val) {
			break
		}
	}
}

// decodeLocalStorageAuth1 decodes a Chromium Local Storage value (0x01 Latin1
// or 0x00 UTF-16LE prefix, optional surrounding JSON quotes) and validates it
// as an auth1_ session token.
func decodeLocalStorageAuth1(val []byte) string {
	if len(val) == 0 {
		return ""
	}
	var s string
	switch val[0] {
	case 0x01:
		s = string(val[1:])
	case 0x00:
		raw := val[1:]
		if len(raw)%2 != 0 {
			return ""
		}
		u16 := make([]uint16, len(raw)/2)
		for i := range u16 {
			u16[i] = binary.LittleEndian.Uint16(raw[2*i : 2*i+2])
		}
		s = string(utf16.Decode(u16))
	default:
		s = string(val)
	}
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "\"")
	if !strings.HasPrefix(s, "auth1_") || len(s) < 22 || s == "auth1_session" {
		return ""
	}
	for i := 0; i < len(s); i++ {
		if !isAuth1Byte(s[i]) {
			return ""
		}
	}
	return s
}

func isAuth1Byte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '-' || b == '.'
}

func readUvarint(buf []byte, pos int) (uint64, int) {
	var val uint64
	var shift uint
	for pos < len(buf) && shift < 64 {
		b := buf[pos]
		pos++
		val |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			return val, pos
		}
		shift += 7
	}
	return val, pos
}

// snappyDecompress decodes a raw Snappy block (as used by LevelDB SSTables).
func snappyDecompress(src []byte) ([]byte, error) {
	uLen, i := readUvarint(src, 0)
	if i == 0 || uLen > maxSnappyBlockSize {
		return nil, errors.New("snappy: invalid uncompressed length")
	}
	out := make([]byte, 0, int(uLen))
	for i < len(src) {
		tag := src[i]
		i++
		switch tag & 3 {
		case 0: // literal
			l := int(tag >> 2)
			var length int
			if l < 60 {
				length = l + 1
			} else {
				nBytes := l - 59
				if i+nBytes > len(src) {
					return nil, errors.New("snappy: truncated literal length")
				}
				for j := 0; j < nBytes; j++ {
					length |= int(src[i+j]) << (8 * j)
				}
				length++
				i += nBytes
			}
			if length < 0 || i+length > len(src) || len(out)+length > maxSnappyBlockSize {
				return nil, errors.New("snappy: literal out of bounds")
			}
			out = append(out, src[i:i+length]...)
			i += length
		case 1: // copy with 1-byte offset
			if i >= len(src) {
				return nil, errors.New("snappy: truncated copy1")
			}
			length := int((tag>>2)&7) + 4
			offset := (int(tag>>5) << 8) | int(src[i])
			i++
			if offset <= 0 || offset > len(out) || len(out)+length > maxSnappyBlockSize {
				return nil, errors.New("snappy: copy1 out of bounds")
			}
			for j := 0; j < length; j++ {
				out = append(out, out[len(out)-offset])
			}
		case 2: // copy with 2-byte offset
			if i+2 > len(src) {
				return nil, errors.New("snappy: truncated copy2")
			}
			length := int(tag>>2) + 1
			offset := int(binary.LittleEndian.Uint16(src[i : i+2]))
			i += 2
			if offset <= 0 || offset > len(out) || len(out)+length > maxSnappyBlockSize {
				return nil, errors.New("snappy: copy2 out of bounds")
			}
			for j := 0; j < length; j++ {
				out = append(out, out[len(out)-offset])
			}
		case 3: // copy with 4-byte offset
			if i+4 > len(src) {
				return nil, errors.New("snappy: truncated copy4")
			}
			length := int(tag>>2) + 1
			offset := int(binary.LittleEndian.Uint32(src[i : i+4]))
			i += 4
			if offset <= 0 || offset > len(out) || len(out)+length > maxSnappyBlockSize {
				return nil, errors.New("snappy: copy4 out of bounds")
			}
			for j := 0; j < length; j++ {
				out = append(out, out[len(out)-offset])
			}
		}
	}
	if uint64(len(out)) != uLen {
		return nil, errors.New("snappy: uncompressed length mismatch")
	}
	return out, nil
}
