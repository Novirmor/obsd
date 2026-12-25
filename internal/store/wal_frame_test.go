package store

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"hash/crc32"
	"reflect"
	"testing"

	"github.com/klauspost/compress/s2"
)

func TestWALFrameRoundTrip(t *testing.T) {
	random := &Batch{SampleTenant: "t1"} // does not compress
	b := make([]byte, 24*50)
	_, _ = rand.Read(b)
	for ; len(b) > 0; b = b[24:] {
		random.Samples = append(random.Samples, MetricPoint{SeriesID: binary.LittleEndian.Uint64(b), T: int64(binary.LittleEndian.Uint64(b[8:])), V: float64(binary.LittleEndian.Uint64(b[16:]))})
	}
	repeated := &Batch{SampleTenant: "t1"}
	for i := range 1000 {
		repeated.Samples = append(repeated.Samples, MetricPoint{SeriesID: uint64(i%10) * 0x9e3779b97f4a7c15, T: 1_767_225_600_000, V: float64(i)})
	}
	var frames []byte
	batches := []*Batch{random, repeated, {}}
	sizes := make([]int, 0, len(batches))
	for _, b := range batches {
		record, err := encodeBatch([]byte{walVersion}, b)
		if err != nil {
			t.Fatal(err)
		}
		at := len(frames)
		frames = appendWALFrame(frames, record)
		sizes = append(sizes, len(frames)-at)
		if len(frames)-at > 8+len(record) {
			t.Errorf("a record of %d bytes became a frame of %d", len(record), len(frames)-at)
		}
	}
	if sizes[1] > 1000*25/2 {
		t.Errorf("1000 repetitive samples take %d bytes", sizes[1])
	}
	for i, want := range batches {
		n := binary.LittleEndian.Uint32(frames)
		payload := frames[8 : 8+n]
		if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(frames[4:]) {
			t.Fatalf("frame %d: bad checksum", i)
		}
		out, err := decodeBatches(payload, nil)
		if err != nil || len(out) != 1 || !reflect.DeepEqual(out[0].Samples, want.Samples) {
			t.Fatalf("frame %d: %d batches, %v", i, len(out), err)
		}
		frames = frames[8+n:]
	}
}

// A valid checksum over a bad block is an error, never an allocation of
// whatever size the block declares.
func TestWALRefusesBadCompressedRecord(t *testing.T) {
	defer func(v int) { walMaxRecord = v }(walMaxRecord)
	walMaxRecord = 1000
	huge := s2.Encode(nil, bytes.Repeat([]byte{0}, 1001)) //nolint:staticcheck // SA1019: the WAL format
	for name, block := range map[string][]byte{"empty": nil, "cut": huge[:3], "too large": huge} {
		if _, err := decodeBatches(append([]byte{walVersionCompressed}, block...), nil); err == nil {
			t.Errorf("%s: decoded", name)
		}
	}
}
