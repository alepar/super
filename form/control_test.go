package form_test

import (
	"math"
	"slices"
	"testing"

	"github.com/alepar/super/form"
)

func TestControlMailboxFilenamesRoundTripAndLexOrder(t *testing.T) {
	id1 := form.NewControlMessageID([8]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef})
	id2 := form.NewControlMessageID([8]byte{0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10})
	if id1 != "m-0123456789abcdef" {
		t.Fatalf("NewControlMessageID = %q, want m-0123456789abcdef", id1)
	}
	if err := form.CheckControlMessageID(id1); err != nil {
		t.Fatalf("CheckControlMessageID(%q): %v", id1, err)
	}

	r0 := form.FormatControlReqName(-5, id1)
	r1 := form.FormatControlReqName(42, id2)
	r2 := form.FormatControlReqName(1_798_707_600_123_456_789, id1)
	r3 := form.FormatControlReqName(math.MaxInt64, id2)

	got := []string{r3, r1, r0, r2}
	slices.Sort(got)
	want := []string{r0, r1, r2, r3}
	if !slices.Equal(got, want) {
		t.Fatalf("lexicographical sort = %v, want FIFO %v", got, want)
	}

	cases := []struct {
		name string
		ts   int64
		id   string
	}{
		{r0, 0, id1},
		{r1, 42, id2},
		{r2, 1_798_707_600_123_456_789, id1},
		{r3, math.MaxInt64, id2},
	}
	for _, tc := range cases {
		ts, id, err := form.ParseControlReqName(tc.name)
		if err != nil {
			t.Fatalf("ParseControlReqName(%q): %v", tc.name, err)
		}
		if ts != tc.ts || id != tc.id {
			t.Fatalf("ParseControlReqName(%q) = (%d, %q), want (%d, %q)", tc.name, ts, id, tc.ts, tc.id)
		}
	}

	ack := form.FormatControlAckName(id1)
	if ack != "ack-m-0123456789abcdef.json" {
		t.Fatalf("FormatControlAckName = %q", ack)
	}
	parsedAckID, err := form.ParseControlAckName(ack)
	if err != nil || parsedAckID != id1 {
		t.Fatalf("ParseControlAckName(%q) = (%q, %v), want (%q, nil)", ack, parsedAckID, err, id1)
	}

	for _, badID := range []string{
		"",
		"m-",
		"m-0123456789abcde",
		"m-0123456789abcdef0",
		"m-0123456789ABCDEF",
		"m-0123456789abcdeg",
		"x-0123456789abcdef",
		"../m-0123456789abcdef",
	} {
		if err := form.CheckControlMessageID(badID); err == nil {
			t.Errorf("CheckControlMessageID(%q) unexpectedly succeeded", badID)
		}
	}

	for _, badReq := range []string{
		"",
		"ack-m-0123456789abcdef.json",
		".tmp-req-0000000000000000001-m-0123456789abcdef.json-abcd",
		"req-123-m-0123456789abcdef.json",
		"req-9999999999999999999-m-0123456789abcdef.json", // overflows int64
		"req-0000000000000000001-m-0123456789ABCDEF.json",
		"req-0000000000000000001-m-short.json",
		"req-0000000000000000001-m-0123456789abcdef.txt",
		"req-+000000000000000001-m-0123456789abcdef.json",
	} {
		if _, _, err := form.ParseControlReqName(badReq); err == nil {
			t.Errorf("ParseControlReqName(%q) unexpectedly succeeded", badReq)
		}
	}

	for _, badAck := range []string{
		"",
		"req-0000000000000000001-m-0123456789abcdef.json",
		"ack-m-0123456789ABCDEF.json",
		"ack-m-short.json",
		"ack-0123456789abcdef.json",
		"ack-m-0123456789abcdef.txt",
	} {
		if _, err := form.ParseControlAckName(badAck); err == nil {
			t.Errorf("ParseControlAckName(%q) unexpectedly succeeded", badAck)
		}
	}
}
