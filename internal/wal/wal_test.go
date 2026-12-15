package wal

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestRepairOnlyTornSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	initial := frame([]byte("node"))
	rec := frame([]byte("sample commit"))
	for k := 0; k <= len(rec); k++ {
		if err := os.WriteFile(path, append(initial, rec[:k]...), 0600); err != nil {
			t.Fatal(err)
		}
		seen := 0
		l, err := Open(path, "node", func(b []byte) error { seen++; return nil })
		if err != nil {
			t.Fatal(err)
		}
		l.Close()
		disk, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if k < len(rec) && (seen != 0 || !bytes.Equal(disk, initial)) {
			t.Fatal("invalid repair", k)
		}
		if k == len(rec) && seen != 1 {
			t.Fatal("lost record")
		}
	}
	for k := range rec {
		damaged := append([]byte(nil), rec...)
		damaged[k] ^= 1
		if err := os.WriteFile(path, append(initial, damaged...), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(path, "node", func([]byte) error { return nil }); err == nil {
			t.Fatal("undetected bit flip", k)
		}
	}
}
func TestLockAndIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	l, err := Open(path, "node", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Open(path, "node", nil); err == nil {
		t.Fatal("second writer")
	}
	l.Close()
	if _, err = Open(path, "other", nil); err == nil {
		t.Fatal("wrong identity")
	}
}
