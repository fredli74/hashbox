//	 ,+---+
//	+---+´|    HASHBOX SOURCE
//	| # | |    Copyright 2015-2026
//	+---+´

package storagedb

import (
	"fmt"
	"testing"

	"github.com/fredli74/bytearray"
	"github.com/fredli74/hashbox/pkg/core"
)

func storeTestBlock(t *testing.T, store *Store, dataType byte, content string, links []core.Byte128) core.Byte128 {
	t.Helper()
	var data bytearray.ByteArray
	if _, err := data.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	block := core.NewHashboxBlock(dataType, data, links)
	id := block.BlockID
	if !store.WriteBlock(block) {
		t.Fatalf("block %x was not stored", id[:])
	}
	block.Release()
	return id
}

// A content check proves a block matches its own id, the id still has to be the
// one the index asked for.
func TestVerifyContentWrongBlock(t *testing.T) {
	dataDir, indexDir := t.TempDir(), t.TempDir()
	store := NewStore(dataDir, indexDir)
	t.Cleanup(store.Close)
	id := storeTestBlock(t, store, core.BlockDataTypeZlib, "pointed away from", nil)
	other := storeTestBlock(t, store, core.BlockDataTypeZlib, "pointed at", nil)

	ixEntry, _, _, err := store.readIXEntry(id)
	if err != nil {
		t.Fatal(err)
	}
	metaFileNumber, metaOffset := ixEntry.location.Get()
	meta := store.ReadBlockMeta(id)
	meta.location = store.ReadBlockMeta(other).location
	store.writeMetaEntry(metaFileNumber, metaOffset, meta)

	err = store.CheckBlockTree(id, make(map[core.Byte128]bool), true, false)
	want := fmt.Sprintf("error reading block %x, metadata cache is pointing to block %x", id[:], other[:])
	if err == nil || err.Error() != want {
		t.Fatalf("CheckBlockTree error = %v, want %q", err, want)
	}
}
