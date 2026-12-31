package main

import (
	"path/filepath"
	"testing"
)

func TestVerifyChainBounds(t *testing.T) {
	var s taskStore
	if err := s.open(filepath.Join(t.TempDir(), "pieces.db")); err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	q := verifyRequest{ID: "movie/1", File: Video{"film.mkv", 8 << 30, file.SHA1}, Length: verifyPrefix, chain: true}
	var local verifyChain
	check := func(offset, length uint64, want bool) {
		t.Helper()
		q.Offset, q.Length = offset, length
		reason := local.accept(q)
		next, ok := s.reservePiece(t.Context(), "friend", "rev", q, Policy{ExtendedVerification: true})
		if ok != want || (reason == "") != want {
			t.Fatalf("offset=%d length=%d allowed=%v local=%q", offset, length, ok, reason)
		}
		if ok {
			if (len(local.Reads) < verifyReads) != validKey(next) {
				t.Fatal("wrong next ticket")
			}
			q.Ticket = next
		}
	}
	check(0, verifyPrefix, true)
	check(0, verifyPiece, true)
	check(verifyPiece, verifyPiece, false)
	check(0, verifyPiece, false)
	check(9<<20, verifyPiece, true)
	check(12<<20, verifyPiece, true)
	check(14<<20, verifyPiece, false)
	check(14<<20, verifyPiece-verifyPrefix, true)
	check(16<<20, 1, false)
	q.Offset, q.Length, q.Ticket = 0, verifyPrefix, ""
	if _, ok := s.reservePiece(t.Context(), "friend", "rev", q, Policy{ExtendedVerification: true}); ok {
		t.Fatal("prefix reset cumulative budget")
	}
}

func TestVerifyChainShortVideo(t *testing.T) {
	var c verifyChain
	q := verifyRequest{File: Video{Size: verifyPiece + 1}, Length: verifyPrefix}
	if c.accept(q) != "" {
		t.Fatal("short prefix")
	}
	q.Ticket = key()
	q.Length = verifyPiece
	if c.accept(q) == "" {
		t.Fatal("short video exceeded old ceiling")
	}
}

func TestVerifyChainCount(t *testing.T) {
	var s taskStore
	if err := s.open(filepath.Join(t.TempDir(), "test.db")); err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	q := verifyRequest{ID: "movie/1", File: Video{"film.mkv", 8 << 30, file.SHA1}, Length: verifyPrefix, chain: true}
	for i := range verifyReads {
		q.Offset = uint64(i) << 22
		next, ok := s.reservePiece(t.Context(), "peer", "rev", q, Policy{ExtendedVerification: true})
		if !ok || (next == "") != (i == verifyReads-1) {
			t.Fatal("read", i+1)
		}
		if i == verifyReads-1 {
			q.Offset += 1 << 22
			if _, ok := s.reservePiece(t.Context(), "peer", "rev", q, Policy{ExtendedVerification: true}); ok {
				t.Fatal("replayed fifth ticket")
			}
		}
		q.Ticket = next
	}
}
