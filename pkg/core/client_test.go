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

// A raw block is handed to the writer, which serializes it, without a data race.
func TestStoreRawBlock(t *testing.T) {
	client := pipeClient(serveBlocks)
	var data bytearray.ByteArray
	_, _ = data.Write([]byte("raw"))
	client.StoreData(BlockDataTypeRaw, data, nil)
	client.Commit()
	client.Close(false)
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
