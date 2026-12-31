package main

import (
	"path/filepath"
	"testing"
)

func TestPerPeerVerificationPolicy(t *testing.T) {
	var s taskStore
	if err := s.open(filepath.Join(t.TempDir(), "tasks.db")); err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	q := verifyRequest{ID: "movie/11", File: Video{"one.mkv", 1 << 30, file.SHA1}, Length: verifyPrefix, chain: true}
	prefix, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{})
	if !ok {
		t.Fatal("default prefix")
	}
	q.Ticket = prefix
	q.Offset = 4 << 20
	q.Length = verifyPiece
	if _, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{}); ok {
		t.Fatal("legacy exceeded 1 MiB")
	}
	if _, ok := s.reservePiece(t.Context(), "old", "rev", q, Policy{ExtendedVerification: true}); !ok {
		t.Fatal("opt in")
	}
	q.Offset, q.Length, q.Ticket = 0, verifyPrefix, ""
	if _, ok := s.reservePiece(t.Context(), "old", "new", q, Policy{}); ok {
		t.Fatal("downgrade erased prior charges")
	}
	if _, ok := s.reservePiece(t.Context(), "other", "rev", q, Policy{}); !ok {
		t.Fatal("other peer was charged")
	}
}
