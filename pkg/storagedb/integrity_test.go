//	 ,+---+
//	+---+´|    HASHBOX SOURCE
//	| # | |    Copyright 2015-2026
//	+---+´

package storagedb

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/fredli74/bytearray"
	"github.com/fredli74/hashbox/pkg/core"
)

type verifyFixture struct {
	dataDir, indexDir string
	root, goodChain   core.Byte128
	badChain, badLeaf core.Byte128
	goodLeaves        []core.Byte128
	orphanBad         core.Byte128
	orphanTree        core.Byte128
}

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

// corruptRawBlock flips the first data byte of a raw block in its data file.
func corruptRawBlock(t *testing.T, store *Store, id core.Byte128) {
	t.Helper()
	meta := store.ReadBlockMeta(id)
	fileNumber, offset := meta.location.Get()
	// marker, block id, link count, links, data type, data length
	offset += 4 + 16 + 4 + int64(16*len(meta.Links)) + 1 + 4
	f, err := os.OpenFile(store.getNumberedFilepath(storageFileTypeData, fileNumber), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, offset); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b, offset); err != nil {
		t.Fatal(err)
	}
}

// newVerifyFixture stores a dataset tree with one corrupt leaf, plus unreferenced
// blocks of which one is corrupt, and returns it closed so a fresh store reads the
// corruption from disk.
func newVerifyFixture(t *testing.T) verifyFixture {
	fx := verifyFixture{dataDir: t.TempDir(), indexDir: t.TempDir()}
	store := NewStore(fx.dataDir, fx.indexDir)
	for i := range 40 {
		fx.goodLeaves = append(fx.goodLeaves, storeTestBlock(t, store, core.BlockDataTypeZlib, strings.Repeat(fmt.Sprintf("leaf %d ", i), 5000), nil))
	}
	fx.badLeaf = storeTestBlock(t, store, core.BlockDataTypeRaw, "raw leaf that rots", nil)
	fx.goodChain = storeTestBlock(t, store, core.BlockDataTypeZlib, "good chain",
		append(append([]core.Byte128{}, fx.goodLeaves[:20]...), fx.goodLeaves[0]))
	fx.badChain = storeTestBlock(t, store, core.BlockDataTypeZlib, "bad chain",
		append(append([]core.Byte128{}, fx.goodLeaves[20:30]...), fx.badLeaf, fx.goodLeaves[30]))
	fx.root = storeTestBlock(t, store, core.BlockDataTypeZlib, "root", []core.Byte128{fx.goodChain, fx.badChain})
	fx.orphanBad = storeTestBlock(t, store, core.BlockDataTypeRaw, "unreferenced raw block that rots", nil)
	fx.orphanTree = storeTestBlock(t, store, core.BlockDataTypeZlib, "unreferenced tree", fx.goodLeaves[31:])
	store.Close()

	store = NewStore(fx.dataDir, fx.indexDir)
	corruptRawBlock(t, store, fx.badLeaf)
	corruptRawBlock(t, store, fx.orphanBad)
	store.Close()
	return fx
}

func TestVerifyContentInvalidate(t *testing.T) {
	fx := newVerifyFixture(t)
	store := NewStore(fx.dataDir, fx.indexDir)
	t.Cleanup(store.Close)

	verified := make(map[core.Byte128]bool)
	err := store.CheckBlockTree(fx.root, verified, true, false)
	want := fmt.Sprintf("error reading block %x, content verification failed", fx.badLeaf[:])
	if err == nil || err.Error() != want {
		t.Fatalf("CheckBlockTree error = %v, want %q", err, want)
	}
	for _, id := range []core.Byte128{fx.root, fx.badChain, fx.badLeaf} {
		if v, checked := verified[id]; !checked || v {
			t.Errorf("block %x: checked %v valid %v, want checked and invalid", id[:], checked, v)
		}
	}
	// the bad chain stops at its corrupt link, so the link after it waits for CheckIndexes
	if _, checked := verified[fx.goodLeaves[30]]; checked {
		t.Errorf("link after the corrupt leaf was checked by the tree walk")
	}

	store.CheckIndexes(verified, true, false)
	bad := map[core.Byte128]bool{fx.root: true, fx.badChain: true, fx.badLeaf: true, fx.orphanBad: true}
	all := append([]core.Byte128{fx.root, fx.goodChain, fx.badChain, fx.badLeaf, fx.orphanBad, fx.orphanTree}, fx.goodLeaves...)
	for _, id := range all {
		if v, checked := verified[id]; !checked || v == bad[id] {
			t.Errorf("block %x: checked %v valid %v, want checked and valid %v", id[:], checked, v, !bad[id])
		}
		if store.DoesBlockExist(id) == bad[id] {
			t.Errorf("block %x: index entry valid %v, want %v", id[:], !bad[id], !bad[id])
		}
	}
}

func TestVerifyContentReadOnlyAborts(t *testing.T) {
	fx := newVerifyFixture(t)
	store := NewStore(fx.dataDir, fx.indexDir)
	t.Cleanup(store.Close)

	defer func() {
		want := fmt.Sprintf("error reading block %x, content verification failed", fx.badLeaf[:])
		if r := recover(); r == nil || fmt.Sprint(r) != want {
			t.Fatalf("panic = %v, want %q", r, want)
		}
	}()
	_ = store.CheckBlockTree(fx.root, make(map[core.Byte128]bool), true, true)
}

func TestVerifyWithoutContent(t *testing.T) {
	fx := newVerifyFixture(t)
	store := NewStore(fx.dataDir, fx.indexDir)
	t.Cleanup(store.Close)

	verified := make(map[core.Byte128]bool)
	if err := store.CheckBlockTree(fx.root, verified, false, true); err != nil {
		t.Fatalf("CheckBlockTree without content: %v", err)
	}
	store.CheckIndexes(verified, false, true)
	if len(verified) != 3+len(fx.goodLeaves)+3 {
		t.Fatalf("verified %d blocks, want %d", len(verified), 3+len(fx.goodLeaves)+3)
	}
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

// The index pass visits a full batch of pending entries while the entry after the
// batch sits read ahead in the same buffered chunk. The batch links to that entry
// and the visit invalidates it, so reading it as valid trips the pass.
func TestVerifyIndexesAfterInvalidatingReadAhead(t *testing.T) {
	slot := func(id core.Byte128) int64 { return int64(calculateIXEntryOffset(id)) }
	chunk := func(offset int64) int64 {
		return (offset - storageFileHeaderSize) / int64(storageFileTypeInfo[storageFileTypeIndex].BufferSize)
	}
	newBlock := func(content string, links []core.Byte128) *core.HashboxBlock {
		var data bytearray.ByteArray
		if _, err := data.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
		return core.NewHashboxBlock(core.BlockDataTypeRaw, data, links)
	}

	// the batch, less its linking block, is index entries only, a stored block each would take minutes of syncs
	var fillers []core.Byte128
	last := int64(0)
	for i := range checkAheadBlocks - 1 {
		fillers = append(fillers, core.Hash([]byte(fmt.Sprintf("filler %d", i))))
		last = max(last, slot(fillers[i]))
	}
	var linking, invalidated *core.HashboxBlock
	for i := 0; linking == nil; i++ {
		x := newBlock(fmt.Sprintf("invalidated %d", i), nil)
		l := newBlock("linking", []core.Byte128{x.BlockID})
		trigger := max(last, slot(l.BlockID))
		if slot(x.BlockID) > trigger && chunk(slot(x.BlockID)) == chunk(trigger) {
			linking, invalidated = l, x
		} else {
			x.Release()
			l.Release()
		}
	}

	dataDir, indexDir := t.TempDir(), t.TempDir()
	store := NewStore(dataDir, indexDir)
	for _, block := range []*core.HashboxBlock{invalidated, linking} {
		if !store.WriteBlock(block) {
			t.Fatalf("block %x was not stored", block.BlockID[:])
		}
		block.Release()
	}
	// fillers point at the meta of the invalidated block, a fault of their own
	target, _, _, err := store.readIXEntry(invalidated.BlockID)
	if err != nil {
		t.Fatal(err)
	}
	// the search above placed every entry by its home slot, a probe would move it
	for _, id := range fillers {
		_, ixFileNumber, ixOffset := store.findIXOffset(id, true)
		if ixFileNumber != 0 || ixOffset != slot(id) {
			t.Fatalf("filler %x probed to %x:%x, home %x", id[:], ixFileNumber, ixOffset, slot(id))
		}
		store.writeIXEntry(ixFileNumber, ixOffset, &StorageIXEntry{flags: entryFlagExists | entryFlagNoLinks, blockID: id, location: target.location}, false)
	}
	for _, id := range []core.Byte128{linking.BlockID, invalidated.BlockID} {
		_, ixFileNumber, ixOffset, err := store.readIXEntry(id)
		if err != nil || ixFileNumber != 0 || ixOffset != slot(id) {
			t.Fatalf("block %x probed to %x:%x, home %x", id[:], ixFileNumber, ixOffset, slot(id))
		}
	}
	store.Close()

	store = NewStore(dataDir, indexDir)
	t.Cleanup(store.Close)
	corruptRawBlock(t, store, invalidated.BlockID)
	verified := make(map[core.Byte128]bool)
	store.CheckIndexes(verified, true, false)
	for _, id := range []core.Byte128{linking.BlockID, invalidated.BlockID} {
		if v, checked := verified[id]; !checked || v {
			t.Errorf("block %x: checked %v valid %v, want checked and invalid", id[:], checked, v)
		}
	}
}

// One check ahead takes at most checkAheadBlocks blocks, so the links of a block
// with more are read a window at a time, not all again for every window.
func TestVerifyReadsOneWindowOfLinks(t *testing.T) {
	store := NewStore(t.TempDir(), t.TempDir())
	t.Cleanup(store.Close)
	var ids []core.Byte128
	for i := range checkAheadBlocks + 1 {
		id := core.Hash([]byte(fmt.Sprintf("link %d", i)))
		_, ixFileNumber, ixOffset := store.findIXOffset(id, true)
		store.writeIXEntry(ixFileNumber, ixOffset, &StorageIXEntry{flags: entryFlagExists | entryFlagNoLinks, blockID: id}, false)
		ids = append(ids, id)
	}
	c := store.newTreeCheck(make(map[core.Byte128]bool), false, true)
	if n := len(c.unchecked(ids)); n != checkAheadBlocks {
		t.Fatalf("read %d index entries of %d links, want %d", n, len(ids), checkAheadBlocks)
	}
}

// The walk fails a block at its first missing link and visits no link after it,
// so reaching that link reports it without checking the rest ahead.
func TestVerifyReportsMissingLinkAtOnce(t *testing.T) {
	store := NewStore(t.TempDir(), t.TempDir())
	t.Cleanup(store.Close)
	missing := core.Hash([]byte("missing"))
	after := storeTestBlock(t, store, core.BlockDataTypeZlib, "after the missing link", nil)
	root := storeTestBlock(t, store, core.BlockDataTypeZlib, "root", []core.Byte128{missing, after})
	ixEntry, _, _, err := store.readIXEntry(root)
	if err != nil {
		t.Fatal(err)
	}

	c := store.newTreeCheck(make(map[core.Byte128]bool), true, false)
	err = c.checkLinks(ixEntry)
	want := fmt.Sprintf("error in block %x, link %x does not exist", root[:], missing[:])
	if err == nil || err.Error() != want {
		t.Fatalf("checkLinks error = %v, want %q", err, want)
	}
	if len(c.verdicts) != 0 {
		t.Errorf("checked %d blocks ahead of the missing link, want 0", len(c.verdicts))
	}
}
