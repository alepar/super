// Package storetest provides a reusable conformance test suite for mcpgw.Store
// implementations, verifying exact-byte payload preservation, empty text reply
// replay, digest verification, conflict handling, anti-resurrection tombstones,
// and reopen persistence. It has zero dependencies on wf or harness.
package storetest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

// RunConformance exercises core mcpgw.Store invariants against fresh stores
// returned by open: exact byte replay (HTML-sensitive characters, whitespace,
// key order, and unicode escapes), empty-text ContentBlock round-trip, digest
// verification and mismatch rejection, conflict refusal on non-matching digests,
// and permanent anti-resurrection tombstones after Revoke.
func RunConformance(t *testing.T, open func(t *testing.T) mcpgw.Store) {
	t.Helper()

	t.Run("exact_byte_replay", func(t *testing.T) {
		ctx := context.Background()
		s := open(t)

		exactPayload := json.RawMessage("{\n  \"z_key\": \"<> & y\",\n  \"a_key\": \"\\u003cscript\\u003e \\u2603\",\n  \"nums\": [ 1,  2, 3 ]\n}")
		digest, err := mcpgw.CanonicalJSONDigest(exactPayload)
		if err != nil {
			t.Fatalf("CanonicalJSONDigest: %v", err)
		}

		if err := s.Put(ctx, "conformance-v1", "exact-bytes", mcpgw.StoreEntry{
			Digest:  digest,
			Payload: exactPayload,
			Meta:    map[string]string{"suite": "conformance"},
		}); err != nil {
			t.Fatalf("Put exact-bytes: %v", err)
		}

		got, ok, err := s.Lookup(ctx, "conformance-v1", "exact-bytes")
		if err != nil || !ok {
			t.Fatalf("Lookup exact-bytes = (ok=%v, err=%v), want hit", ok, err)
		}
		if got.Digest != digest {
			t.Fatalf("Digest = %q, want %q", got.Digest, digest)
		}
		if !bytes.Equal(got.Payload, exactPayload) {
			t.Fatalf("Payload bytes mutated:\ngot:  %q\nwant: %q", string(got.Payload), string(exactPayload))
		}
		if got.Meta["suite"] != "conformance" {
			t.Fatalf("Meta = %+v, want suite=conformance", got.Meta)
		}
	})

	t.Run("empty_text_reply_replay", func(t *testing.T) {
		ctx := context.Background()
		s := open(t)

		origReply := mcpgw.Reply{
			Content: []mcpgw.ContentBlock{
				mcpgw.TextContent(""),
				mcpgw.TextContent("<tag>&value</tag>"),
			},
			ResultMeta:   json.RawMessage(`{"trace":"t-1"}`),
			Completeness: mcpgw.CompletenessComplete,
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(origReply); err != nil {
			t.Fatalf("encode reply: %v", err)
		}
		rawBytes := buf.Bytes()
		if len(rawBytes) > 0 && rawBytes[len(rawBytes)-1] == '\n' {
			rawBytes = rawBytes[:len(rawBytes)-1]
		}
		payload := json.RawMessage(rawBytes)
		digest, err := mcpgw.CanonicalJSONDigest(payload)
		if err != nil {
			t.Fatalf("CanonicalJSONDigest: %v", err)
		}

		if err := s.Put(ctx, "conformance-v1", "empty-text", mcpgw.StoreEntry{
			Digest:  digest,
			Payload: payload,
		}); err != nil {
			t.Fatalf("Put empty-text: %v", err)
		}

		got, ok, err := s.Lookup(ctx, "conformance-v1", "empty-text")
		if err != nil || !ok {
			t.Fatalf("Lookup empty-text = (ok=%v, err=%v)", ok, err)
		}
		if !bytes.Equal(got.Payload, payload) {
			t.Fatalf("Reply payload mutated:\ngot:  %s\nwant: %s", string(got.Payload), string(payload))
		}

		var decoded mcpgw.Reply
		if err := json.Unmarshal(got.Payload, &decoded); err != nil {
			t.Fatalf("Unmarshal Reply: %v", err)
		}
		if len(decoded.Content) != 2 || decoded.Content[0].Type != "text" || decoded.Content[0].Text != "" {
			t.Fatalf("decoded Content[0] = %+v, want empty text block", decoded.Content)
		}
		remarshaled, err := json.Marshal(decoded.Content[0])
		if err != nil {
			t.Fatalf("Marshal Content[0]: %v", err)
		}
		if string(remarshaled) != `{"type":"text","text":""}` {
			t.Fatalf("Marshal(TextContent(\"\")) = %s, want {\"type\":\"text\",\"text\":\"\"}", string(remarshaled))
		}
	})

	t.Run("digest_mismatch_rejected", func(t *testing.T) {
		ctx := context.Background()
		s := open(t)

		payload := json.RawMessage(`{"x":1}`)
		wrongDigest, _ := mcpgw.CanonicalJSONDigest(json.RawMessage(`{"x":2}`))
		err := s.Put(ctx, "conformance-v1", "bad-digest", mcpgw.StoreEntry{
			Digest:  wrongDigest,
			Payload: payload,
		})
		if !errors.Is(err, mcpgw.ErrStoreDigestMismatch) {
			t.Fatalf("Put wrong digest = %v, want ErrStoreDigestMismatch", err)
		}
		if _, ok, lerr := s.Lookup(ctx, "conformance-v1", "bad-digest"); lerr != nil || ok {
			t.Fatalf("Lookup after rejected Put = (ok=%v, err=%v), want miss", ok, lerr)
		}
	})

	t.Run("conflict_and_anti_resurrection", func(t *testing.T) {
		ctx := context.Background()
		s := open(t)

		p1 := json.RawMessage(`{"v":1}`)
		d1, _ := mcpgw.CanonicalJSONDigest(p1)
		p2 := json.RawMessage(`{"v":2}`)
		d2, _ := mcpgw.CanonicalJSONDigest(p2)

		if err := s.Put(ctx, "conformance-v1", "k1", mcpgw.StoreEntry{Digest: d1, Payload: p1}); err != nil {
			t.Fatalf("Put p1: %v", err)
		}
		// Idempotent repeat succeeds.
		if err := s.Put(ctx, "conformance-v1", "k1", mcpgw.StoreEntry{Digest: d1, Payload: p1}); err != nil {
			t.Fatalf("idempotent Put p1: %v", err)
		}
		// Conflicting digest is refused without overwriting p1.
		if err := s.Put(ctx, "conformance-v1", "k1", mcpgw.StoreEntry{Digest: d2, Payload: p2}); !errors.Is(err, mcpgw.ErrStoreConflict) {
			t.Fatalf("conflicting Put = %v, want ErrStoreConflict", err)
		}
		got, ok, err := s.Lookup(ctx, "conformance-v1", "k1")
		if err != nil || !ok || !bytes.Equal(got.Payload, p1) {
			t.Fatalf("Lookup after conflict = (%+v, ok=%v, err=%v), want original p1", got, ok, err)
		}

		// Revoke creates permanent tombstone; re-putting under same namespace/key fails,
		// while writing under a new versioned namespace ("conformance-v2") succeeds.
		if err := s.Revoke(ctx, "conformance-v1", "k1", "superseded"); err != nil {
			t.Fatalf("Revoke: %v", err)
		}
		if _, ok, err := s.Lookup(ctx, "conformance-v1", "k1"); err != nil || ok {
			t.Fatalf("Lookup after Revoke = (ok=%v, err=%v), want miss", ok, err)
		}
		if err := s.Put(ctx, "conformance-v1", "k1", mcpgw.StoreEntry{Digest: d1, Payload: p1}); !errors.Is(err, mcpgw.ErrStoreConflict) {
			t.Fatalf("resurrection Put = %v, want ErrStoreConflict", err)
		}
		if err := s.Put(ctx, "conformance-v2", "k1", mcpgw.StoreEntry{Digest: d2, Payload: p2}); err != nil {
			t.Fatalf("versioned namespace Put = %v, want nil", err)
		}
	})
}

// RunPersistentConformance verifies that entries and anti-resurrection tombstones
// survive closing/discarding one Store handle and reopening another at the same directory.
func RunPersistentConformance(t *testing.T, openAt func(t *testing.T, dir string) mcpgw.Store) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()

	s1 := openAt(t, dir)
	payload := json.RawMessage("{\n  \"html\": \"<a href='x'>&amp;</a>\",\n  \"trail\": 1\n}")
	digest, err := mcpgw.CanonicalJSONDigest(payload)
	if err != nil {
		t.Fatalf("CanonicalJSONDigest: %v", err)
	}
	if err := s1.Put(ctx, "persist-v1", "live-key", mcpgw.StoreEntry{
		Digest:  digest,
		Payload: payload,
	}); err != nil {
		t.Fatalf("s1.Put live-key: %v", err)
	}
	if err := s1.Put(ctx, "persist-v1", "tombstone-key", mcpgw.StoreEntry{
		Digest:  digest,
		Payload: payload,
	}); err != nil {
		t.Fatalf("s1.Put tombstone-key: %v", err)
	}
	if err := s1.Revoke(ctx, "persist-v1", "tombstone-key", "retired"); err != nil {
		t.Fatalf("s1.Revoke tombstone-key: %v", err)
	}

	s2 := openAt(t, dir)
	got, ok, err := s2.Lookup(ctx, "persist-v1", "live-key")
	if err != nil || !ok || !bytes.Equal(got.Payload, payload) {
		t.Fatalf("reopened Lookup(live-key) = (%+v, ok=%v, err=%v)", got, ok, err)
	}
	if _, ok, err := s2.Lookup(ctx, "persist-v1", "tombstone-key"); err != nil || ok {
		t.Fatalf("reopened Lookup(tombstone-key) = (ok=%v, err=%v), want miss", ok, err)
	}
	if err := s2.Put(ctx, "persist-v1", "tombstone-key", mcpgw.StoreEntry{
		Digest:  digest,
		Payload: payload,
	}); !errors.Is(err, mcpgw.ErrStoreConflict) {
		t.Fatalf("reopened Put(tombstone-key) = %v, want ErrStoreConflict", err)
	}
}
