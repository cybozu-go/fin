package backup

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"testing"

	"github.com/cybozu-go/fin/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type diffRecord struct {
	offset, length uint64
	data           []byte // nil for a zero record
}

type diffPart struct {
	fromSnap, toSnap string
	imageSize        uint64
	records          []diffRecord
}

// readDiffPart parses a stored part in the RBD diff v1 format
// (cf. https://docs.ceph.com/en/tentacle/dev/rbd-diff/).
func readDiffPart(t *testing.T, path string) *diffPart {
	t.Helper()

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	r := bytes.NewReader(raw)

	header := make([]byte, len("rbd diff v1\n"))
	_, err = io.ReadFull(r, header)
	require.NoError(t, err)
	require.Equal(t, "rbd diff v1\n", string(header))

	readU64 := func() uint64 {
		var v uint64
		require.NoError(t, binary.Read(r, binary.LittleEndian, &v))
		return v
	}
	readName := func() string {
		var n int32
		require.NoError(t, binary.Read(r, binary.LittleEndian, &n))
		require.True(t, n >= 0 && int64(n) <= int64(r.Len()), "name length %d out of range in %s", n, path)
		name := make([]byte, n)
		_, err := io.ReadFull(r, name)
		require.NoError(t, err)
		return string(name)
	}

	part := &diffPart{}
	for {
		tag, err := r.ReadByte()
		require.NoError(t, err, "diff part %s ends without the end record", path)
		switch tag {
		case 'f':
			part.fromSnap = readName()
		case 't':
			part.toSnap = readName()
		case 's':
			part.imageSize = readU64()
		case 'w':
			rec := diffRecord{offset: readU64(), length: readU64()}
			require.LessOrEqual(t, rec.length, uint64(r.Len()), "data record length in %s", path)
			rec.data = make([]byte, rec.length)
			_, err := io.ReadFull(r, rec.data)
			require.NoError(t, err)
			part.records = append(part.records, rec)
		case 'z':
			part.records = append(part.records, diffRecord{offset: readU64(), length: readU64()})
		case 'e':
			require.Zero(t, r.Len(), "trailing bytes after the end record in %s", path)
			return part
		default:
			require.Failf(t, "unknown record", "tag %q in %s", tag, path)
		}
	}
}

// assertDiffPartContents checks the header and records of part idx. Each
// record must lie in the part after the previous record and carry target's
// bytes, and the records must cover every byte that differs from base, where
// bytes past len(base) count as zero. Records may also cover unchanged bytes.
func assertDiffPartContents(
	t *testing.T, path string, idx, partCount int, partSize uint64,
	sourceSnapName, targetSnapName string, base, target []byte,
) {
	t.Helper()

	got := readDiffPart(t, path)

	wantFrom, wantTo := job.CalcSnapshotNamesWithOffset(sourceSnapName, targetSnapName, idx, partCount, partSize)
	assert.Equal(t, wantFrom, got.fromSnap, "part %d from snapshot", idx)
	assert.Equal(t, wantTo, got.toSnap, "part %d to snapshot", idx)
	assert.Equal(t, uint64(len(target)), got.imageSize, "part %d image size", idx)

	partStart := uint64(idx) * partSize
	partEnd := min(partStart+partSize, uint64(len(target)))

	covered := make([]bool, len(target))
	prevEnd := partStart
	for _, rec := range got.records {
		require.GreaterOrEqual(t, rec.offset, prevEnd, "part %d record at %d overlaps or precedes the previous one", idx, rec.offset)
		require.LessOrEqual(t, rec.offset, partEnd, "part %d record offset", idx)
		require.LessOrEqual(t, rec.length, partEnd-rec.offset, "part %d record end", idx)
		want := target[rec.offset : rec.offset+rec.length]
		if rec.data == nil {
			assert.Equal(t, make([]byte, rec.length), want, "part %d zero record at %d", idx, rec.offset)
		} else {
			assert.Equal(t, want, rec.data, "part %d data record at %d", idx, rec.offset)
		}
		for i := rec.offset; i < rec.offset+rec.length; i++ {
			covered[i] = true
		}
		prevEnd = rec.offset + rec.length
	}

	for i := partStart; i < partEnd; i++ {
		var baseByte byte
		if i < uint64(len(base)) {
			baseByte = base[i]
		}
		if baseByte != target[i] && !covered[i] {
			require.Failf(t, "changed byte not in diff", "part %d: byte %d differs (%#x -> %#x) but no record covers it",
				idx, i, baseByte, target[i])
		}
	}
}

// assertRawImageContents checks that the raw image is wantLen bytes long and
// holds want followed by zeros. wantLen is a separate argument because an
// image expanded too far would otherwise pass: its extra bytes are zero too.
func assertRawImageContents(t *testing.T, path string, want []byte, wantLen int) {
	t.Helper()

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, wantLen, len(got), "raw image length")
	require.GreaterOrEqual(t, len(got), len(want))
	assert.True(t, bytes.Equal(want, got[:len(want)]), "raw image contents differ from the snapshot")
	assert.Equal(t, make([]byte, len(got)-len(want)), got[len(want):], "raw image padding must be zero")
}
