package meta

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestCASLeasesAndHTTP(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.json")
	m, err := NewMem(path)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := Serve(m, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c := Dial(srv.Addr())
	ctx := context.Background()
	ok, rev, err := c.CAS(ctx, "/k", 0, []byte("v1"))
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, _, _ := c.CAS(ctx, "/k", 0, []byte("x")); ok {
		t.Fatal("create of an existing key must fail")
	}
	if ok, _, _ := c.CAS(ctx, "/k", rev+100, []byte("x")); ok {
		t.Fatal("stale CAS must fail")
	}
	if ok, _, _ := c.CAS(ctx, "/k", rev, []byte("v2")); !ok {
		t.Fatal("CAS at current revision must succeed")
	}
	kv, _ := c.Get(ctx, "/k")
	if string(kv.Value) != "v2" {
		t.Fatal(string(kv.Value))
	}
	// Leases: a session keeps its key alive; an abandoned one expires.
	s1, err := NewSession(c, 300*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := NewSession(c, 300*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	c.Put(ctx, "/w/1", []byte("a"), s1.Lease)
	c.Put(ctx, "/w/2", []byte("b"), s2.Lease)
	s2.Abandon()
	time.Sleep(700 * time.Millisecond)
	kvs, _ := c.List(ctx, "/w/")
	if len(kvs) != 1 || kvs[0].Key != "/w/1" {
		t.Fatalf("after expiry: %+v", kvs)
	}
	s1.Close() // revoke: immediate
	if kvs, _ := c.List(ctx, "/w/"); len(kvs) != 0 {
		t.Fatalf("after revoke: %+v", kvs)
	}
	m.Close()
	// Persistence.
	m2, err := NewMem(path)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	if kv, _ := m2.Get(ctx, "/k"); kv == nil || string(kv.Value) != "v2" {
		t.Fatal("not persisted")
	}
}
