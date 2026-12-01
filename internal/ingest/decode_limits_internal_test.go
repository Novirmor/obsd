package ingest

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/golang/snappy"
)

// A few bytes of snappy header must not make the decoder allocate the
// length they claim.
func TestSnappyDeclaredLengthBounded(t *testing.T) {
	bomb := binary.AppendUvarint(nil, 1<<31) // claims 2 GiB, carries nothing
	for name, decode := range map[string]func() error{
		"remote write": func() error {
			_, _, _, _, err := DecodeRemoteWrite(httptest.NewRequest("POST", "/", bytes.NewReader(bomb)), 1<<20)
			return err
		},
		"loki": func() error {
			_, _, err := DecodeLokiPush(httptest.NewRequest("POST", "/", bytes.NewReader(bomb)), 1<<20)
			return err
		},
	} {
		if err := decode(); !errors.Is(err, ErrDecodedTooLarge) {
			t.Errorf("%s: err = %v, want ErrDecodedTooLarge", name, err)
		}
	}
	ok := snappy.Encode(nil, []byte(strings.Repeat("a", 1000)))
	if err := checkSnappyLen(ok, 1<<20); err != nil {
		t.Fatalf("small block refused: %v", err)
	}
}

// capReader fails past its limit instead of truncating the body.
func TestCapReader(t *testing.T) {
	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	w.Write(bytes.Repeat([]byte("x"), 10000))
	w.Close()
	r, err := gzip.NewReader(bytes.NewReader(gz.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(&capReader{r: r, n: 9999}); !errors.Is(err, ErrDecodedTooLarge) {
		t.Fatalf("over the cap: err = %v, want ErrDecodedTooLarge", err)
	}
	r, _ = gzip.NewReader(bytes.NewReader(gz.Bytes()))
	if b, err := io.ReadAll(&capReader{r: r, n: 10000}); err != nil || len(b) != 10000 {
		t.Fatalf("at the cap: %d bytes, err %v", len(b), err)
	}
}
