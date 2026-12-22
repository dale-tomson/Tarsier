package logs

import (
	"bytes"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/dale-tomson/Tarsier/internal/model"
)

func TestEncodeRecord_UTF8SafeTruncation(t *testing.T) {
	cases := []struct {
		name  string
		ch    string
		bytes int
	}{
		{name: "TwoByte", ch: "\u00e9", bytes: 2},
		{name: "ThreeByte", ch: "\u65e5", bytes: 3},
		{name: "FourByte", ch: "\U00020000", bytes: 4},
	}
	for _, tc := range cases {
		for cut := 1; cut < tc.bytes; cut++ {
			t.Run(tc.name, func(t *testing.T) {
				prefix := bytes.Repeat([]byte("a"), MaxLineLength-(tc.bytes-cut))
				line := append(append(prefix, []byte(tc.ch)...), []byte(strings.Repeat("b", 16))...)
				enc := EncodeRecord(nil, model.LogEntry{
					Timestamp: time.Unix(0, 0).UTC(),
					Message:   line,
				})
				entry, consumed, err := DecodeRecord(enc, "1")
				if err != nil || consumed != len(enc) {
					t.Fatalf("DecodeRecord: consumed=%d len=%d err=%v", consumed, len(enc), err)
				}
				if len(entry.Message) > MaxLineLength {
					t.Fatalf("decoded length %d exceeds MaxLineLength", len(entry.Message))
				}
				if !utf8.Valid(entry.Message) {
					t.Fatal("decoded message is not valid UTF-8")
				}
				if len(entry.Message) != len(prefix) {
					t.Fatalf("decoded length %d, want prefix length %d", len(entry.Message), len(prefix))
				}
			})
		}
	}

	// Non-truncated valid UTF-8 passes through unchanged.
	msg := []byte("plain \u00e9 \u65e5 \U00020000")
	enc := EncodeRecord(nil, model.LogEntry{Timestamp: time.Unix(0, 0).UTC(), Message: msg})
	entry, _, err := DecodeRecord(enc, "1")
	if err != nil || !bytes.Equal(entry.Message, msg) {
		t.Fatalf("non-truncated message changed: err=%v got=%q", err, entry.Message)
	}
}
