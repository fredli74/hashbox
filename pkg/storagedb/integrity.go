//	 ,+---+
//	+---+´|    HASHBOX SOURCE
//	| # | |    Copyright 2015-2026
//	+---+´

package storagedb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync"

	"github.com/fredli74/hashbox/pkg/core"
)

func forwardToDataMarker(reader *core.BufferedReader) (int64, error) {
	offset := int64(0)
	for {
		peek, err := reader.Peek(4)
		if err != nil {
			return offset, err
		}
		if uint32(peek[3])|uint32(peek[2])<<8|uint32(peek[1])<<16|uint32(peek[0])<<24 == storageDataMarker {
			core.Log(core.LogDebug, "Jumped %d bytes to next data marker in %s", offset, reader.File.Name())
			return offset, nil
		}
		_, err = reader.Discard(1)
		if err != nil {
			return offset, err
		}
		offset++
	}
}

func (store *Store) CheckStorageFiles() (errorCount int) {
	for fileType := 0; fileType < len(storageFileTypeInfo); fileType++ {
		for fileNumber := int32(0); ; fileNumber++ {
			filename := store.getNumberedFilepath(fileType, fileNumber)

			f, err := core.OpenBufferedFile(filename, storageFileTypeInfo[fileType].BufferSize, 0, 0666)
			if err != nil {
				break // no more files
			}
			func() {
				defer func() {
					core.AbortOnError(f.Close())
				}()

				var header storageFileHeader
				err = binary.Read(f.Reader, binary.BigEndian, &header.filetype)
				if err != nil {
					core.Log(core.LogError, "Unable to read file type from file header in file %s", filename)
					errorCount++
					return
				} else if header.filetype != storageFileTypeInfo[fileType].Type {
					core.Log(core.LogError, "Incorrect filetype in file %s: %x (should be %x)", filename, header.filetype, storageFileTypeInfo[fileType].Type)
					errorCount++
					return
				} else {
					core.AbortOnError(binary.Read(f.Reader, binary.BigEndian, &header.version))
					if header.version != storageVersion {
						core.Log(core.LogError, "Incorrect file version in file %s: %x (should be %x)", filename, header.version, storageVersion)
						errorCount++
						return
					}
				}
			}()
		}
	}
	return errorCount
}

func (store *Store) RecoverData(startfile int32, endfile int32) (repairCount int) {
	var dataEntry StorageDataEntry
	defer dataEntry.Release()

	for datFileNumber := int32(startfile); ; datFileNumber++ {
		if endfile >= 0 && datFileNumber > endfile {
			break
		}
		var datFile = store.getNumberedFile(storageFileTypeData, datFileNumber, false)
		if datFile == nil {
			break // no more data
		}

		datSize := datFile.Size()
		core.Log(core.LogInfo, "Scanning data file #%d (%s)", datFileNumber, core.HumanSize(datSize))
		_, err := datFile.Reader.Seek(storageFileHeaderSize, io.SeekStart)
		core.AbortOnError(err)

		var lastProgress = -1
		brokenSpot := int64(0)
		for offset := int64(storageFileHeaderSize); offset < datSize; {
			blockOffset := offset
			skipToNextBlock := false

			skip, err := skipDataGap(datFile.Reader)
			if err != nil {
				core.Log(core.LogError, "Error reading data gap at %x:%x (%s)", datFileNumber, blockOffset, err)
				skipToNextBlock = true
			} else {
				offset += skip
				blockOffset = offset
			}
			if !skipToNextBlock {
				if err := func() (err interface{}) {
					defer func() { err = recover() }()
					offset += int64(dataEntry.Unserialize(datFile.Reader))
					return nil
				}(); err != nil {
					err := fmt.Errorf("error reading dataEntry at %x:%x (%s)", datFileNumber, blockOffset, err)
					core.Log(core.LogError, "%v", err)
					skipToNextBlock = true
				} else if err := func() (err interface{}) {
					defer func() { err = recover() }()
					if !dataEntry.block.VerifyBlock() {
						panic(errors.New("content verification failed"))
					}
					return nil
				}(); err != nil {
					err := fmt.Errorf("error verifying block %x (type %d, size %d) at %x:%x (%s)", dataEntry.block.BlockID, dataEntry.block.DataType, dataEntry.block.Data.Len(), datFileNumber, blockOffset, err)
					core.Log(core.LogError, "%v", err)
					skipToNextBlock = true
				}
			}
			if skipToNextBlock {
				if brokenSpot == 0 {
					brokenSpot = blockOffset
				}
				offset = blockOffset + 1
				_, err := datFile.Reader.Seek(offset, io.SeekStart)
				core.AbortOnError(err)
				if o, err := forwardToDataMarker(datFile.Reader); err == nil {
					offset += o
					core.Log(core.LogInfo, "Skipped forward to next block at %x:%x", datFileNumber, offset)
					continue
				} else {
					core.Log(core.LogInfo, "Skipped forward until %v", err)
					break
				}
			}

			dataSize := uint32(offset - blockOffset)

			if blockOffset > storageOffsetLimit {
				core.Log(core.LogError, "Offset %x for block %x is beyond offset limit, forcing a move", blockOffset, dataEntry.block.BlockID[:])
				brokenSpot = blockOffset
			}
			if brokenSpot > 0 && blockOffset-brokenSpot < 12 {
				moveFileNum, moveOffset, moveFile := store.findFreeOffset(storageFileTypeData, -1)
				core.Log(core.LogDebug, "Rewriting block %x at (%x:%x)", dataEntry.block.BlockID[:], moveFileNum, moveOffset)
				moveSize := uint32(dataEntry.Serialize(moveFile.Writer))
				core.ASSERT(moveSize == dataSize, "incorrect move size")

				core.Log(core.LogTrace, "Creating new meta for block %x", dataEntry.block.BlockID[:])
				metaEntry := StorageMetaEntry{blockID: dataEntry.block.BlockID, DataSize: dataSize, Links: dataEntry.block.Links}
				metaEntry.location.Set(moveFileNum, moveOffset)
				core.AbortOnError(moveFile.Sync())
				metaFileNumber, metaOffset := store.writeMetaEntry(0, 0, &metaEntry)

				core.Log(core.LogTrace, "Creating new index for block %x", dataEntry.block.BlockID[:])
				ixEntry, ixFileNumber, ixOffset, err := store.readIXEntry(dataEntry.block.BlockID)
				if err != nil {
					ixEntry = &StorageIXEntry{flags: entryFlagExists, blockID: dataEntry.block.BlockID}
				}
				ixEntry.location.Set(metaFileNumber, metaOffset)
				store.writeIXEntry(ixFileNumber, ixOffset, ixEntry, false)
				continue
			} else if brokenSpot > 0 {
				core.Log(core.LogTrace, "Creating a free space marker at %x:%x (skip %d bytes)", datFileNumber, brokenSpot, blockOffset-brokenSpot)
				_, err := datFile.Writer.Seek(brokenSpot, io.SeekStart)
				core.AbortOnError(err)
				writeDataGap(datFile.Writer, blockOffset-brokenSpot)
				brokenSpot = 0
			}

			rewriteIX := false
			ixEntry, ixFileNumber, ixOffset, err := store.readIXEntry(dataEntry.block.BlockID)
			if err != nil {
				core.Log(core.LogDebug, "Orphan block at %x:%x (%s)", datFileNumber, blockOffset, err.Error())
				ixEntry = &StorageIXEntry{flags: entryFlagExists, blockID: dataEntry.block.BlockID}
				rewriteIX = true
			} else {
				metaFileNumber, metaOffset := ixEntry.location.Get()
				metaEntry, err := store.readMetaEntry(metaFileNumber, metaOffset)
				if err != nil {
					core.Log(core.LogWarning, "Metadata cache error for block %x (%s)", dataEntry.block.BlockID[:], err.Error())
					rewriteIX = true
				} else {
					f, o := metaEntry.location.Get()
					if f != datFileNumber || o != blockOffset {
						core.Log(core.LogWarning, "Metadata cache location error for block %x (%x:%x != %x:%x)", dataEntry.block.BlockID[:], f, o, datFileNumber, blockOffset)
						rewriteIX = true
					}
					if metaEntry.DataSize != dataSize {
						core.Log(core.LogWarning, "Metadata cache size error for block %x (%x != %x)", dataEntry.block.BlockID[:], metaEntry.DataSize, dataSize)
						rewriteIX = true
					}
					linksOk := true
					if len(metaEntry.Links) != len(dataEntry.block.Links) {
						linksOk = false
					} else {
						for i := range metaEntry.Links {
							if metaEntry.Links[i].Compare(dataEntry.block.Links[i]) != 0 {
								linksOk = false
							}
						}
					}
					if !linksOk {
						core.Log(core.LogWarning, "Metadata cache block links mismatch for block %x", dataEntry.block.BlockID[:])
						rewriteIX = true
					}
				}
			}
			if ixEntry.flags&entryFlagNoLinks == entryFlagNoLinks && len(dataEntry.block.Links) > 0 {
				if !rewriteIX {
					core.Log(core.LogWarning, "Block %x has %d links but the index NoLinks flag is set", dataEntry.block.BlockID[:], len(dataEntry.block.Links))
				}
				ixEntry.flags &^= entryFlagNoLinks
				rewriteIX = true
			} else if ixEntry.flags&entryFlagNoLinks == 0 && len(dataEntry.block.Links) == 0 {
				if !rewriteIX {
					core.Log(core.LogWarning, "Block %x has no links but the index NoLinks flag is not set", dataEntry.block.BlockID[:])
				}
				ixEntry.flags |= entryFlagNoLinks
				rewriteIX = true
			}

			if !rewriteIX {
				core.Log(core.LogTrace, "Block %x (%x:%x) verified", dataEntry.block.BlockID[:], datFileNumber, blockOffset)
			} else {
				core.Log(core.LogTrace, "REPAIRING meta for block %x", dataEntry.block.BlockID[:])
				metaEntry := StorageMetaEntry{blockID: dataEntry.block.BlockID, DataSize: dataSize, Links: dataEntry.block.Links}
				metaEntry.location.Set(datFileNumber, blockOffset)
				metaFileNumber, metaOffset := store.writeMetaEntry(0, 0, &metaEntry)

				core.Log(core.LogTrace, "REPAIRING index for block %x", dataEntry.block.BlockID[:])
				ixEntry.location.Set(metaFileNumber, metaOffset)
				store.writeIXEntry(ixFileNumber, ixOffset, ixEntry, false)
				repairCount++
			}

			p := int(offset * 100 / datSize)
			if p > lastProgress {
				lastProgress = p
				fmt.Printf("%d%%\r", lastProgress)
			}
		}
		if brokenSpot > 0 {
			core.Log(core.LogDebug, "Truncating file %x at %x", datFileNumber, brokenSpot)
			core.AbortOnError(datFile.Writer.File.Truncate(brokenSpot))
		}
		store.setDeadSpace(storageFileTypeData, datFileNumber, 0, false)
	}
	return
}

// treeCheck is one walk over block trees. The checks of each block by itself run
// ahead of the walk on all cores, and the walk takes their verdicts in link order,
// so what it reports, invalidates and aborts on keeps that order.
type treeCheck struct {
	store          *Store
	verifiedBlocks map[core.Byte128]bool
	verdicts       map[core.Byte128]*verdict // checked ahead, not yet visited
	fullVerify     bool
	readOnly       bool
}

type verdict struct {
	ixEntry *StorageIXEntry
	fault   error
	crash   any // a worker panic would bypass the server's recover and kill the process, the visit raises it on the walk goroutine
}

type blockRead struct {
	verdict   *verdict
	metaEntry *StorageMetaEntry
	data      StorageDataEntry
}

// checkAheadBlocks is how many blocks are checked between waits for the workers,
// enough that the cores idling through the end of each wait cost little.
const checkAheadBlocks = 4096

// checkAhead checks the blocks next in walk order: next and, depth first, what
// they link to. The store is read on this goroutine only, its file pool is not safe for
// concurrent use. The checks, where the inflate and hash of a full verify spend
// the CPU, run on all cores, so a worker per core plus this goroutine hold one
// block each.
func (c *treeCheck) checkAhead(next []*StorageIXEntry) {
	reads := make(chan *blockRead)
	var workers sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		workers.Go(func() {
			for r := range reads {
				func() {
					defer func() { r.verdict.crash = recover() }()
					r.verdict.fault = r.fault(c.fullVerify)
				}()
			}
		})
	}

	stack := slices.Clone(next)
	slices.Reverse(stack)
	for checked := 0; len(stack) > 0 && checked < checkAheadBlocks; {
		ixEntry := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		// stacked twice when two blocks link to it before it is reached
		if _, visited := c.verifiedBlocks[ixEntry.blockID]; visited || c.verdicts[ixEntry.blockID] != nil {
			continue
		}
		v := &verdict{ixEntry: ixEntry}
		c.verdicts[ixEntry.blockID] = v
		checked++
		r := c.read(v)
		if r == nil {
			continue
		}
		links := c.unchecked(r.metaEntry.Links)
		slices.Reverse(links)
		stack = append(stack, links...)
		reads <- r
	}
	close(reads)
	workers.Wait()
}

// read reads the block of v for its check, or leaves the fault or crash on v.
func (c *treeCheck) read(v *verdict) (r *blockRead) {
	defer func() { v.crash = recover() }()
	r, v.fault = c.store.readBlock(v.ixEntry, c.fullVerify)
	if r != nil {
		r.verdict = v
	}
	return r
}

func (store *Store) readBlock(ixEntry *StorageIXEntry, fullVerify bool) (*blockRead, error) {
	metaFileNumber, metaOffset := ixEntry.location.Get()
	metaEntry, err := store.readMetaEntry(metaFileNumber, metaOffset)
	if err != nil {
		return nil, err
	}

	dataFileNumber, dataOffset := metaEntry.location.Get()
	dataFile := store.getNumberedFile(storageFileTypeData, dataFileNumber, false)
	if dataFile == nil {
		return nil, fmt.Errorf("error reading block from file %x, file does not exist", dataFileNumber)
	}

	r := &blockRead{metaEntry: metaEntry}
	core.Log(core.LogTrace, "Read %x:%x block %x", dataFileNumber, dataOffset, ixEntry.blockID[:])
	_, err = dataFile.Reader.Seek(dataOffset, io.SeekStart)
	core.AbortOnError(err)
	if fullVerify {
		r.data.Unserialize(dataFile.Reader)
	} else {
		r.data.UnserializeHeader(dataFile.Reader)
		r.data.block = &core.HashboxBlock{}
		r.data.block.UnserializeHeader(dataFile.Reader)
	}
	return r, nil
}

func (r *blockRead) fault(fullVerify bool) error {
	defer r.data.Release()
	ixEntry, metaEntry, block := r.verdict.ixEntry, r.metaEntry, r.data.block
	dataFileNumber, dataOffset := metaEntry.location.Get()

	if block.BlockID.Compare(ixEntry.blockID) != 0 {
		return fmt.Errorf("error reading block %x, metadata cache is pointing to block %x", ixEntry.blockID[:], block.BlockID[:])
	}
	if fullVerify {
		block.UncompressData()
		if !block.VerifyBlock() {
			return fmt.Errorf("error reading block %x, content verification failed", ixEntry.blockID[:])
		}
		core.Log(core.LogTrace, "Block %x location %x:%x and content verified (%s, %.0f%% compr)", ixEntry.blockID[:], dataFileNumber, dataOffset, core.HumanSize(int64(block.CompressedSize)), float64(100.0*float64(block.UncompressedSize-block.CompressedSize)/float64(block.UncompressedSize)))
	} else {
		core.Log(core.LogTrace, "Block %x location %x:%x verified", ixEntry.blockID[:], dataFileNumber, dataOffset)
	}

	if len(metaEntry.Links) > 0 && ixEntry.flags&entryFlagNoLinks == entryFlagNoLinks {
		return fmt.Errorf("error reading block %x, index is marked having no links but the metadata cache has %d links", ixEntry.blockID[:], len(metaEntry.Links))
	}
	if len(metaEntry.Links) == 0 && ixEntry.flags&entryFlagNoLinks == 0 {
		return fmt.Errorf("error reading block %x, index is marked having links but the metadata cache has 0 links", ixEntry.blockID[:])
	}
	if len(metaEntry.Links) != len(block.Links) {
		return fmt.Errorf("error reading block %x, metadata cache links mismatch", ixEntry.blockID[:])
	}
	for i := range metaEntry.Links {
		if metaEntry.Links[i].Compare(block.Links[i]) != 0 {
			return fmt.Errorf("error reading block %x, metadata cache links mismatch", ixEntry.blockID[:])
		}
	}
	return nil
}

// unchecked returns the index entries of the first checkAheadBlocks ids neither
// visited nor checked ahead. One check ahead takes no more, and reading the rest
// would read the remaining links of a block once per check ahead. It stops at an
// id without a valid entry: the visit of its linking block fails there and visits
// no link after it.
func (c *treeCheck) unchecked(ids []core.Byte128) []*StorageIXEntry {
	var entries []*StorageIXEntry
	for _, id := range ids {
		if len(entries) == checkAheadBlocks {
			break
		}
		if _, checked := c.verifiedBlocks[id]; checked || c.verdicts[id] != nil {
			continue
		}
		ixEntry, _, _, err := c.store.readIXEntry(id)
		if err != nil {
			break
		}
		entries = append(entries, ixEntry)
	}
	return entries
}

func (c *treeCheck) visit(v *verdict) error {
	if v.crash != nil {
		panic(v.crash)
	}
	ixEntry := v.ixEntry
	delete(c.verdicts, ixEntry.blockID)
	err := v.fault
	if err == nil {
		err = c.checkLinks(ixEntry)
	}
	if err == nil {
		c.verifiedBlocks[ixEntry.blockID] = true
	} else {
		c.verifiedBlocks[ixEntry.blockID] = false
		if c.readOnly {
			core.Abort("%v", err)
		} else {
			core.Log(core.LogDebug, "%v", err)
			c.store.InvalidateIXEntry(ixEntry.blockID)
		}
	}
	return err
}

func (c *treeCheck) checkLinks(ixEntry *StorageIXEntry) error {
	metaEntry, err := c.store.readMetaEntry(ixEntry.location.Get())
	core.AbortOnError(err) // checkAhead has read it
	for i, r := range metaEntry.Links {
		v, checked := c.verifiedBlocks[r]
		if !checked {
			if c.verdicts[r] == nil {
				c.checkAhead(c.unchecked(metaEntry.Links[i:]))
			}
			ahead := c.verdicts[r]
			if ahead == nil {
				return fmt.Errorf("error in block %x, link %x does not exist", ixEntry.blockID[:], r[:])
			}
			if err := c.visit(ahead); err != nil {
				return err
			}
		} else if !v {
			return fmt.Errorf("error in block %x, link %x is invalid", ixEntry.blockID[:], r[:])
		}
	}
	return nil
}

func (store *Store) newTreeCheck(verifiedBlocks map[core.Byte128]bool, fullVerify bool, readOnly bool) *treeCheck {
	return &treeCheck{store: store, verifiedBlocks: verifiedBlocks, verdicts: make(map[core.Byte128]*verdict), fullVerify: fullVerify, readOnly: readOnly}
}

func (store *Store) CheckBlockTree(blockID core.Byte128, verifiedBlocks map[core.Byte128]bool, fullVerify bool, readOnly bool) error {
	ixEntry, _, _, err := store.readIXEntry(blockID)
	if err != nil {
		return err
	}
	// the index entry of a block found invalid was invalidated, failing the read above, or the run aborted
	if v, checked := verifiedBlocks[blockID]; checked {
		core.ASSERT(v, "Block %x was previously marked invalid", blockID[:])
		return nil // a dataset state sharing its root with one checked before
	}
	c := store.newTreeCheck(verifiedBlocks, fullVerify, readOnly)
	c.checkAhead([]*StorageIXEntry{ixEntry})
	return c.visit(c.verdicts[blockID])
}

func (store *Store) CheckIndexes(verifiedBlocks map[core.Byte128]bool, fullVerify bool, readOnly bool) {
	var ixEntry StorageIXEntry
	c := store.newTreeCheck(verifiedBlocks, fullVerify, readOnly)
	var pending []*StorageIXEntry
	visitPending := func() {
		for i, e := range pending {
			// an earlier one may have linked to it
			if _, checked := verifiedBlocks[e.blockID]; !checked {
				if c.verdicts[e.blockID] == nil {
					c.checkAhead(pending[i:])
				}
				if err := c.visit(c.verdicts[e.blockID]); err != nil {
					core.Log(core.LogWarning, "Block tree for %x was marked invalid: %v", e.blockID[:], err)
				}
			}
		}
		pending = pending[:0]
	}

	for ixFileNumber := int32(0); ; ixFileNumber++ {
		ixFile := store.getNumberedFile(storageFileTypeIndex, ixFileNumber, false)
		if ixFile == nil {
			break // no more indexes
		}

		ixSize := ixFile.Size()
		core.Log(core.LogInfo, "Checking index file #%d (%s)", ixFileNumber, core.HumanSize(ixSize))
		if ixSize%storageIXEntrySize != storageFileHeaderSize {
			core.Abort("Index file %x size is not evenly divisable by the index entry size, file must be damaged", ixFileNumber)
		}

		func() {
			reader, err := core.OpenBufferedReader(ixFile.Path, 32768, ixFile.Flag)
			core.AbortOnError(err)
			defer func() {
				core.AbortOnError(reader.File.Close())
			}()

			_, err = reader.Seek(storageFileHeaderSize, io.SeekStart)
			core.AbortOnError(err)

			lastProgress := -1
			for offset := int64(storageFileHeaderSize); offset < ixSize; offset += storageIXEntrySize {
				n := int64(ixEntry.Unserialize(reader))
				core.ASSERT(n == storageIXEntrySize, n) // ixEntry unserialize broken ?

				if ixEntry.flags&entryFlagInvalid == entryFlagInvalid {
					core.Log(core.LogDebug, "Skipping invalid index entry for %x found at %x:%x", ixEntry.blockID[:], ixFileNumber, offset)
				} else if ixEntry.flags&entryFlagExists == entryFlagExists {
					o := int64(calculateIXEntryOffset(ixEntry.blockID))
					if offset < o {
						core.Abort("Block %x found on an invalid offset %x, it should be >= %x", ixEntry.blockID[:], offset, o)
					}

					v, checked := verifiedBlocks[ixEntry.blockID]
					if !checked {
						e := ixEntry
						pending = append(pending, &e)
						if len(pending) == checkAheadBlocks {
							visitPending()
						}
					} else {
						core.ASSERT(v, "Block %x was previously marked invalid", ixEntry.blockID[:])
					}
				}

				p := int(offset * 100 / ixSize)
				if p > lastProgress {
					lastProgress = p
					fmt.Printf("%d%%\r", lastProgress)
				}
			}
			visitPending()
		}()
	}
}
