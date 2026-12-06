//	 ,+---+
//	+---+´|    HASHBOX SOURCE
//	| # | |    Copyright 2015-2026
//	+---+´

// Package core provides Hashbox core primitives.
package core

import (
	"encoding/binary"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fredli74/bytearray"
)

// pipeClient returns a client connected over a pipe to serve, which runs on its own goroutine.
func pipeClient(serve func(server net.Conn)) *Client {
	clientSide, serverSide := net.Pipe()
	go serve(serverSide)
	client := NewClient("", "account name", Hash([]byte("password")))
	client.connection = NewTimeoutConn(clientSide, DEFAULT_CONNECTION_TIMEOUT)
	return client
}

func TestClientInit(t *testing.T) {
	client := pipeClient(func(serverSide net.Conn) {
		var SessionNonce Byte128
		binary.BigEndian.PutUint64(SessionNonce[0:], uint64(time.Now().UnixNano()))
		binary.BigEndian.PutUint32(SessionNonce[8:], 0x01234567)
		binary.BigEndian.PutUint32(SessionNonce[12:], 0x89abcdef)
		ReadMessage(serverSide)
		WriteMessage(serverSide, &ProtocolMessage{Num: 0, Type: MsgTypeGreeting & MsgTypeServerMask, Data: &MsgServerGreeting{SessionNonce}})
		ReadMessage(serverSide)
		WriteMessage(serverSide, &ProtocolMessage{Num: 1, Type: MsgTypeAuthenticate & MsgTypeServerMask})
		ReadMessage(serverSide)
		WriteMessage(serverSide, &ProtocolMessage{Num: 2, Type: MsgTypeGoodbye & MsgTypeServerMask})
	})
	client.Authorize()
	client.Close(true)
}

// A dispatch racing Close sees the client closing without a data race. The race detector flags an unordered
// pair in either order, so the test leaves them unordered: a sink swallows the message if it gets through first.
func TestDispatchRacingClose(t *testing.T) {
	client := pipeClient(func(server net.Conn) { _, _ = io.Copy(io.Discard, server) })
	dispatched := make(chan struct{})
	go func() {
		defer close(dispatched)
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(RemoteError); !ok {
					t.Errorf("a dispatch racing Close raised %v, not the close error", r)
				}
			}
		}()
		client.dispatchMessage(MsgTypeGoodbye, nil, nil, nil)
	}()
	client.Close(false)
	<-dispatched
}

// A message dispatched after Close raises the close error instead of being dropped.
func TestDispatchAfterClose(t *testing.T) {
	client := pipeClient(func(server net.Conn) { _, _ = io.Copy(io.Discard, server) })
	client.Close(false)
	defer func() {
		if _, ok := recover().(RemoteError); !ok {
			t.Error("a dispatch after Close did not raise the close error")
		}
	}()
	client.dispatchMessage(MsgTypeAllocateBlock, &MsgClientAllocateBlock{}, nil, nil)
}

type countingConn struct {
	net.Conn
	writes *atomic.Int32
}

func (c countingConn) Write(b []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(b)
}

// serveBlocks has none of the blocks asked for and stores every block written, until the connection closes.
func serveBlocks(server net.Conn) {
	defer func() { _ = recover() }() // the client closed the connection
	for {
		msg := ReadMessage(server)
		switch d := msg.Data.(type) {
		case *MsgClientAllocateBlock:
			WriteMessage(server, &ProtocolMessage{Num: msg.Num, Type: MsgTypeReadBlock & MsgTypeServerMask, Data: &MsgServerReadBlock{BlockID: d.BlockID}})
		case *MsgClientWriteBlock:
			WriteMessage(server, &ProtocolMessage{Num: msg.Num, Type: MsgTypeAcknowledgeBlock & MsgTypeServerMask, Data: &MsgServerAcknowledgeBlock{BlockID: d.Block.BlockID}})
			msg.Release()
		}
	}
}

// Streamed messages share writes to the connection instead of costing one per field.
func TestStreamedMessagesShareWrites(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	go serveBlocks(serverSide)
	var writes atomic.Int32
	client := NewClient("", "account name", Hash([]byte("password")))
	client.connection = NewTimeoutConn(countingConn{clientSide, &writes}, DEFAULT_CONNECTION_TIMEOUT)
	blockIDs := make([]Byte128, 1000)
	for i := range blockIDs {
		blockIDs[i] = Hash([]byte{byte(i), byte(i >> 8)})
	}
	if missing := client.MissingBlocks(blockIDs); len(missing) != len(blockIDs) {
		t.Fatalf("%d of %d blocks reported missing", len(missing), len(blockIDs))
	}
	client.Close(false)
	if n := writes.Load(); n >= int32(len(blockIDs)) {
		t.Errorf("%d writes for %d messages", n, len(blockIDs))
	}
}

// A raw block is handed to the writer, which serializes it, without a data race.
func TestStoreRawBlock(t *testing.T) {
	client := pipeClient(serveBlocks)
	var data bytearray.ByteArray
	_, _ = data.Write([]byte("raw"))
	client.StoreData(BlockDataTypeRaw, data, nil)
	client.Commit()
	client.Close(false)
}

// A stored block completes as soon as its replies arrive, and the next one is queued as soon as there is room.
func TestStoreBlockWakesWaiters(t *testing.T) {
	client := pipeClient(serveBlocks)
	client.QueueMax = bytearray.ChunkQuantize(1) // room for one block, each waits for the one before
	const blocks = 20
	start := time.Now()
	for i := range blocks {
		var data bytearray.ByteArray
		_, _ = data.Write([]byte{byte(i)})
		client.StoreData(BlockDataTypeRaw, data, nil)
	}
	for !client.Done() {
		time.Sleep(time.Millisecond)
	}
	client.Close(false)
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Errorf("%d blocks took %v", blocks, elapsed)
	}
}

// refuseAll answers every message with a server error, until the connection closes.
func refuseAll(server net.Conn) {
	defer func() { _ = recover() }() // the client closed the connection
	for {
		msg := ReadMessage(server)
		WriteMessage(server, &ProtocolMessage{Num: msg.Num, Type: MsgTypeError & MsgTypeServerMask, Data: &MsgServerError{ErrorMessage: "refused"}})
	}
}

// A fatal connection error reaches a caller waiting for the queue to drain.
func TestFatalErrorReachesDone(t *testing.T) {
	client := pipeClient(refuseAll)
	var data bytearray.ByteArray
	_, _ = data.Write([]byte("block"))
	client.StoreData(BlockDataTypeRaw, data, nil)
	defer client.Close(false)
	defer func() {
		if _, ok := recover().(RemoteError); !ok {
			t.Error("Done did not raise the connection error")
		}
	}()
	for deadline := time.Now().Add(5 * time.Second); !client.Done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("Done still waits after the connection failed")
		}
	}
}

// A fatal connection error wakes a StoreBlock waiting for room with the error, and stops the send workers.
func TestFatalErrorWakesWaiters(t *testing.T) {
	client := pipeClient(refuseAll)
	client.QueueMax = bytearray.ChunkQuantize(1) // room for one block, the second waits for it
	defer client.Close(false)
	raised := make(chan any, 1)
	go func() {
		defer func() { raised <- recover() }()
		for i := range 2 {
			var data bytearray.ByteArray
			_, _ = data.Write([]byte{byte(i)})
			client.StoreData(BlockDataTypeRaw, data, nil)
		}
	}()
	select {
	case r := <-raised:
		if _, ok := r.(RemoteError); !ok {
			t.Fatalf("StoreBlock raised %v, not the connection error", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StoreBlock still waits after the connection failed")
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		client.dispatchMutex.Lock()
		workers := client.sendworkers
		client.dispatchMutex.Unlock()
		if workers == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d send workers still wait after the connection failed", workers)
		}
	}
}

// A block larger than the whole queue is still stored, alone.
func TestStoreBlockLargerThanQueue(t *testing.T) {
	client := pipeClient(serveBlocks)
	client.QueueMax = 1
	defer client.Close(false)
	stored := make(chan any, 1)
	go func() {
		defer func() { stored <- recover() }()
		var data bytearray.ByteArray
		_, _ = data.Write([]byte("block"))
		client.StoreData(BlockDataTypeRaw, data, nil)
		for !client.Done() {
			time.Sleep(time.Millisecond)
		}
	}()
	select {
	case r := <-stored:
		if r != nil {
			t.Fatalf("storing raised %v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StoreBlock still waits for room the queue can never have")
	}
}

// A call still waiting for its reply when the client closes is released with an error.
func TestCloseReleasesWaiter(t *testing.T) {
	received := make(chan struct{})
	client := pipeClient(func(server net.Conn) {
		ReadMessage(server)
		close(received)
		_, _ = io.Copy(io.Discard, server) // never answers
	})
	raised := make(chan any, 1)
	go func() {
		defer func() { raised <- recover() }()
		client.GetAccountInfo()
	}()
	<-received
	client.Close(false)
	select {
	case r := <-raised:
		if _, ok := r.(RemoteError); !ok {
			t.Fatalf("the waiting call raised %v, not a RemoteError", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the waiting call still waits after Close")
	}
}

// A Close that waits for its Goodbye reply overlaps a second Close without closing anything twice.
func TestOverlappingClose(t *testing.T) {
	received := make(chan struct{})
	client := pipeClient(func(server net.Conn) {
		ReadMessage(server)
		close(received)
		_, _ = io.Copy(io.Discard, server) // never answers
	})
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		client.Close(true)
	}()
	<-received
	client.Close(false)
	<-closed
}

// A polite Close sends its Goodbye behind the block writes already handed to the writer, the server reads nothing after it.
func TestGoodbyeFollowsQueuedWrites(t *testing.T) {
	release := make(chan struct{})
	order := make(chan uint32, 3)
	client := pipeClient(func(server net.Conn) {
		defer func() { _ = recover() }() // the client closed the connection
		<-release                        // the writer blocks on the first message until everything is queued
		for {
			msg := ReadMessage(server)
			order <- msg.Type
			msg.Release()
			if msg.Type == MsgTypeGoodbye {
				WriteMessage(server, &ProtocolMessage{Num: msg.Num, Type: MsgTypeGoodbye & MsgTypeServerMask})
				return
			}
			WriteMessage(server, &ProtocolMessage{Num: msg.Num, Type: MsgTypeAcknowledgeBlock & MsgTypeServerMask, Data: &MsgServerAcknowledgeBlock{}})
		}
	})
	client.dispatchMessage(MsgTypeAllocateBlock, &MsgClientAllocateBlock{}, nil, nil)
	var data bytearray.ByteArray
	_, _ = data.Write([]byte("block"))
	block := NewHashboxBlock(BlockDataTypeRaw, data, nil)
	defer block.Release()
	for len(client.dispatchChannel) > 0 { // the writer holds the first message
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond) // and waits in its flush
	client.blockWriteChannel <- &messageDispatch{msg: &ProtocolMessage{Type: MsgTypeWriteBlock, Data: &MsgClientWriteBlock{Block: block}}}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		client.Close(true)
	}()
	// the write and the Goodbye wait for the writer, unless it was not yet in its flush
	for deadline := time.Now().Add(time.Second); len(client.dispatchChannel)+len(client.blockWriteChannel) < 2 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	close(release)
	<-closed
	close(order)
	var types []uint32
	for msgType := range order {
		types = append(types, msgType)
	}
	if len(types) != 3 || types[1] != MsgTypeWriteBlock || types[2] != MsgTypeGoodbye {
		t.Errorf("the server read %x, the block write was not before the Goodbye", types)
	}
}

// Close while the client reconnects returns without a data race on the connection being replaced.
func TestCloseDuringReconnect(t *testing.T) {
	client := pipeClient(func(server net.Conn) {
		ReadMessage(server)
		_ = server.Close() // the connection is lost, the client retries
	})
	client.ServerAddress = "127.0.0.1:1" // refused, every retry fails
	client.RetryWait = time.Millisecond
	client.dispatchMessage(MsgTypeAllocateBlock, &MsgClientAllocateBlock{}, nil, nil)
	time.Sleep(50 * time.Millisecond)
	client.Close(false)
}

// Close, polite or not, does not wait out the pause before a reconnect.
func TestCloseWakesRetryWait(t *testing.T) {
	for _, polite := range []bool{false, true} {
		client := pipeClient(func(server net.Conn) {
			ReadMessage(server)
			_ = server.Close() // the connection is lost, the client waits to retry
		})
		client.ServerAddress = "127.0.0.1:1"
		client.RetryWait = time.Hour
		client.dispatchMessage(MsgTypeAllocateBlock, &MsgClientAllocateBlock{}, nil, nil)
		time.Sleep(50 * time.Millisecond)
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			client.Close(polite)
		}()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatalf("Close(%v) still waits for the reconnect", polite)
		}
	}
}
