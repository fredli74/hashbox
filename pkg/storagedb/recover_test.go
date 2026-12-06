//	 ,+---+
//	+---+´|    HASHBOX SOURCE
//	| # | |    Copyright 2015-2026
//	+---+´

package storagedb

import (
	"bytes"
	"os"
	"testing"

	"github.com/fredli74/hashbox/pkg/core"
)

// appendToFile appends raw bytes to a storage file, as a write cut short by a crash leaves them.
func appendToFile(t *testing.T, store *Store, fileType int, fileNumber int32, data []byte) {
	t.Helper()
	f, err := os.OpenFile(store.getNumberedFilepath(fileType, fileNumber), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRecoverDataGapPastEnd(t *testing.T) {
	dataDir, indexDir := t.TempDir(), t.TempDir()
	store := NewStore(dataDir, indexDir)
	id := storeTestBlock(t, store, core.BlockDataTypeZlib, "before the gap", nil)
	store.Close()

	store = NewStore(dataDir, indexDir)
	t.Cleanup(store.Close)
	var gap bytes.Buffer
	core.WriteBytes(&gap, []byte("Cgap"))
	core.WriteInt64(&gap, 1<<40)
	appendToFile(t, store, storageFileTypeData, 0, gap.Bytes())

	store.RecoverData(0, -1)
	block := store.ReadBlock(id)
	if block == nil {
		t.Fatalf("block %x is gone after recover", id[:])
	}
	block.Release()
}
