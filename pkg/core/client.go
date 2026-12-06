//	 ,+---+
//	+---+´|    HASHBOX SOURCE
//	| # | |    Copyright 2015-2026
//	+---+´

// Package core provides Hashbox core primitives.
package core

import (
	"bufio"
	"io"
	"runtime/debug"
	"slices"

	"github.com/fredli74/bytearray"

	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const DEFAULT_QUEUE_SIZE int64 = 32 * 1024 * 1024 // 32 MiB max memory
const DEFAULT_CONNECTION_TIMEOUT time.Duration = 5 * time.Minute

type messageDispatch struct {
	msg           *ProtocolMessage
	returnChannel chan *ProtocolMessage
	entry         *blockQueueEntry // the queue's own allocate or write, only its reply moves the entry's state
}

type Client struct {
	// variables used in atomic operations (declared first to make sure they are 32 / 64 bit aligned)
	msgNum              uint32 // protocol message number, 32-bit because there are no 16-bit atomic functions
	sendworkers         int32  // number of active send workers
	transmittedBlocks   int32  // number of transmitted blocks
	skippedBlocks       int32  // number of skipped blocks
	blockQueueLen       int32  // number of items in block queue
	blockQueueSize      int64  // queue size in bytes
	WriteData           int64  // total data written
	WriteDataCompressed int64  // total compressed data written

	Session
	AccessKey Byte128 // = hmac^20000( AccountName "*ACCESS*KEY*PAD*", md5( password ))

	ServerAddress string
	connection    *TimeoutConn // ioHandler's own, it is replaced under dispatchMutex, where Close takes it to close

	wg          sync.WaitGroup
	EnablePaint bool

	QueueMax   int64         // max size of the outgoing block queue (in bytes)
	ThreadMax  int32         // maximum number of goroutines started by send queue (defaults to runtime.NumCPU)
	RetryMax   int           // max retry attempts; -1 means retry forever, 0 disables retries
	RetryWait  time.Duration // interval between retries
	retryCount int           // total retries this session

	closing chan struct{} // closed under dispatchMutex when Close starts, see isClosing

	// mutex protected
	dispatchMutex  sync.Mutex
	queueChanged   *sync.Cond // on dispatchMutex, wakes the send workers and StoreBlock
	blockQueueMap  map[Byte128]*blockQueueEntry
	blockQueueList []*blockQueueEntry

	dispatchChannel   chan *messageDispatch // input to goroutine; buffered list of outgoing messages to dispatch
	blockWriteChannel chan *messageDispatch // input to goroutine; blocks handed over in queue order
	errorChannel      chan struct{}         // closed when the client stops, see stop; the writer stops on it
	lastError         error                 // why the client stopped: a fatal error or Close

	inflightMutex sync.Mutex
	inflight      []*messageDispatch // numbered and waiting for a reply, in send order, resent after a reconnect
}

// RemoteError marks a failure of the client or the server, as opposed to damage
// found in the data itself. Nothing can be read after one is raised, so a caller
// recovering block reads must not treat it as a bad block.
type RemoteError struct{ error }

func (e RemoteError) Unwrap() error { return e.error }

func NewClient(address string, account string, accesskey Byte128) *Client {

	client := &Client{
		ServerAddress: address,
		AccessKey:     accesskey,
		Session: Session{
			AccountNameH: Hash([]byte(account)),
		},
		blockQueueMap: make(map[Byte128]*blockQueueEntry),

		QueueMax:  DEFAULT_QUEUE_SIZE,
		ThreadMax: int32(runtime.NumCPU() / 2),
		RetryMax:  -1,
		RetryWait: 15 * time.Second,

		dispatchChannel:   make(chan *messageDispatch, 1024),
		blockWriteChannel: make(chan *messageDispatch, maxInFlight),
		closing:           make(chan struct{}),
	}

	client.queueChanged = sync.NewCond(&client.dispatchMutex)

	if address != "" {
		client.Connect()
	}
	client.errorChannel = make(chan struct{})
	client.wg.Add(1)
	go client.ioHandler()

	return client
}

var lastPaint string = "\n"

func (c *Client) Paint(what string) {
	if c.EnablePaint && (what != "\n" || what != lastPaint) {
		fmt.Print(what)
		lastPaint = what
	}
}

var errClientClosed = errors.New("client closed")

func (c *Client) isClosing() bool {
	select {
	case <-c.closing:
		return true
	default:
		return false
	}
}

// stop releases everything that waits on the client with err: a waiting reply, StoreBlock and the send workers.
// The first err stays, a panic after Close is part of closing. Called with dispatchMutex held.
func (c *Client) stop(err error) {
	if c.lastError != nil {
		return
	}
	c.lastError = RemoteError{err}
	c.queueChanged.Broadcast()
	close(c.errorChannel)
}

// Close stops the client. A polite Close first sends Goodbye as the last message, behind the blocks already handed
// to the writer, and waits for its reply: the server reads nothing after a Goodbye.
func (c *Client) Close(polite bool) {
	c.dispatchMutex.Lock()
	wasClosing := c.isClosing()
	if !wasClosing {
		close(c.closing) // no message or block write is queued from here
	}
	c.dispatchMutex.Unlock()
	if polite && !wasClosing {
		func() {
			defer func() {
				r := recover()
				if r != nil {
					Log(LogDebug, "Error sending Goodbye message to server (%v)", r)
				}
			}()
			waiter := make(chan *ProtocolMessage, 1)
			select {
			case c.blockWriteChannel <- &messageDispatch{msg: &ProtocolMessage{Type: MsgTypeGoodbye}, returnChannel: waiter}:
			case <-c.errorChannel:
				panic(c.lastError)
			}
			c.waitReply(waiter)
		}()
	}
	c.dispatchMutex.Lock()
	c.stop(errClientClosed) // another Close may have stopped it while this one waited for its Goodbye
	connection := c.connection
	c.dispatchMutex.Unlock()

	if connection != nil {
		_ = connection.Close() // wakes a blocking read or write, the connection may already be closed after an error
	}
	c.wg.Wait()
}

const (
	blockStateNew int32 = iota
	blockStateRequested
	blockStateProcessing
	blockStateProcessed
	blockStateSending
	blockStateCompleted
)

type blockQueueEntry struct {
	state int32
	block *HashboxBlock
}

// queueBlock queues a block that is not in the queue, it returns nil while the queue is full. A block larger than
// QueueMax is let into an empty queue, nothing else would ever make room for it. Called with dispatchMutex held.
func (c *Client) queueBlock(block *HashboxBlock) *blockQueueEntry {
	ASSERT(c.blockQueueMap[block.BlockID] == nil, "ASSERT! Block %x already in queue", block.BlockID)
	var size int64
	if block.Compressed {
		size = bytearray.ChunkQuantize(int64(block.CompressedSize))
	} else {
		size = bytearray.ChunkQuantize(int64(block.UncompressedSize))
	}
	if len(c.blockQueueList) > 0 && atomic.LoadInt64(&c.blockQueueSize)+size > c.QueueMax {
		return nil
	}

	entry := &blockQueueEntry{state: int32(blockStateNew), block: block}
	c.blockQueueMap[block.BlockID] = entry
	c.blockQueueList = append(c.blockQueueList, entry)
	atomic.AddInt64(&c.blockQueueSize, size)
	atomic.AddInt32(&c.blockQueueLen, 1)

	Log(LogTrace, "Queue block %x (queue=%d)", block.BlockID, len(c.blockQueueList))

	if c.sendworkers < 1 || c.sendworkers < c.ThreadMax {
		c.sendworkers++
		go func() {
			for done := false; !done; {
				var workItem *blockQueueEntry

				// Process split into two, first queue traversal under lock, then processing without lock
				c.dispatchMutex.Lock()
				// Blocks are handed to the writer under the lock and in queue order, so a parent never reaches
				// the server before its children. Later blocks may be written while earlier ones wait for their ACK.
				inOrder := !c.isClosing() // a closing client hands the writer no more blocks
				for i := 0; workItem == nil && i < len(c.blockQueueList); i++ {
					entry := c.blockQueueList[i]
					switch entry.state {
					case blockStateNew: // ignore for now, waiting for the allocate response
						inOrder = false
					case blockStateRequested:
						workItem = entry
						entry.state = blockStateProcessing
					case blockStateProcessing: // skip, being compressed
						inOrder = false
					case blockStateProcessed:
						// only workers fill the write channel while the client is not closing, under this lock, so a send with room never blocks
						if inOrder && len(c.blockWriteChannel) < cap(c.blockWriteChannel) {
							entry.state = blockStateSending
							atomic.AddInt64(&c.WriteData, int64(entry.block.UncompressedSize))
							atomic.AddInt64(&c.WriteDataCompressed, int64(entry.block.CompressedSize))
							atomic.AddInt32(&c.transmittedBlocks, 1)
							c.Paint("*")
							Log(LogTrace, "Upload block %x (links=%d, size=%d, compressed=%d)", entry.block.BlockID, len(entry.block.Links), entry.block.UncompressedSize, entry.block.CompressedSize)
							// the writer owns the block from here, its Serialize rewrites the sizes of a raw block
							c.blockWriteChannel <- &messageDispatch{msg: &ProtocolMessage{Type: MsgTypeWriteBlock, Data: &MsgClientWriteBlock{Block: entry.block}}, entry: entry}
						} else {
							inOrder = false
						}
					case blockStateSending: // skip, waiting for ACK
					case blockStateCompleted:
						if entry.block.Compressed {
							atomic.AddInt64(&c.blockQueueSize, -bytearray.ChunkQuantize(int64(entry.block.CompressedSize)))
						} else {
							atomic.AddInt64(&c.blockQueueSize, -bytearray.ChunkQuantize(int64(entry.block.UncompressedSize)))
						}
						entry.block.Release()
						delete(c.blockQueueMap, entry.block.BlockID)
						c.blockQueueList = append(c.blockQueueList[:i], c.blockQueueList[i+1:]...)
						atomic.AddInt32(&c.blockQueueLen, -1)
						c.queueChanged.Broadcast() // StoreBlock may have room now
						i--                        // adjust index
					default:
						Abort("ASSERT! Invalid state %d for blockQueue entry", entry.state)
					}
				}
				if workItem == nil {
					if len(c.blockQueueList) == 0 || c.lastError != nil {
						done = true
						c.sendworkers--
					} else { // every change that makes work is broadcast: a reply (one comes for each block the writer drains), a compression, stop
						c.queueChanged.Wait()
					}
				}
				c.dispatchMutex.Unlock()

				// Compress the work item outside the lock
				if workItem != nil {
					if !workItem.block.Compressed {
						workItem.block.CompressData()
						diff := bytearray.ChunkQuantize(int64(workItem.block.UncompressedSize)) - bytearray.ChunkQuantize(int64(workItem.block.CompressedSize))
						atomic.AddInt64(&c.blockQueueSize, -diff)
					}
					c.dispatchMutex.Lock()
					ASSERT(workItem.state == blockStateProcessing, "ASSERT! Invalid state %d for blockQueue entry", workItem.state)
					workItem.state = blockStateProcessed
					c.queueChanged.Broadcast()
					c.dispatchMutex.Unlock()
				}
			}
		}()
	}

	return entry
}

func (c *Client) handshake(connection *TimeoutConn) {
	data := c.singleExchange(connection, &messageDispatch{msg: &ProtocolMessage{Type: MsgTypeGreeting, Data: &MsgClientGreeting{Version: ProtocolVersion}}}).Data
	if data == nil {
		panic(errors.New("server did not respond correctly to handshake"))
	}
	r := data.(*MsgServerGreeting)
	clientTime := uint64(time.Now().Unix())
	serverTime := binary.BigEndian.Uint64(r.SessionNonce[:]) / 1000000000
	if clientTime < serverTime-600 || clientTime > serverTime+600 {
		panic(errors.New("connection refused, system time difference between client and server is more than 10 minutes"))
	}

	c.SessionNonce = r.SessionNonce
}

func (c *Client) authenticate(connection *TimeoutConn) {
	c.GenerateSessionKey(c.AccessKey)
	c.singleExchange(connection, &messageDispatch{msg: &ProtocolMessage{Type: MsgTypeAuthenticate, Data: &MsgClientAuthenticate{
		AccountNameH:    c.AccountNameH,
		AuthenticationH: DeepHmac(1, c.AccountNameH[:], c.SessionKey),
	}}})
}

func (c *Client) Handshake() {
	c.handshake(c.connection)
}

func (c *Client) Authorize() {
	c.handshake(c.connection)
	c.authenticate(c.connection)
}

// Dial opens a new socket connection and wraps it in a TimeoutConn. A closing client gets none, its Close has
// already taken the connection it closes.
func (c *Client) Dial() {
	conn, err := net.Dial("tcp", c.ServerAddress)
	AbortOnError(err)
	c.dispatchMutex.Lock()
	defer c.dispatchMutex.Unlock()
	if c.isClosing() {
		_ = conn.Close()
		panic(errClientClosed)
	}
	c.connection = NewTimeoutConn(conn, DEFAULT_CONNECTION_TIMEOUT)
}

func (c *Client) Connect() {
	c.Dial()
	c.Authorize()
}

// singleExchange sends one message and waits for its reply, used for the handshake before streaming starts.
func (c *Client) singleExchange(connection *TimeoutConn, outgoing *messageDispatch) *ProtocolMessage {
	outgoing.msg.Num = uint16(atomic.AddUint32(&c.msgNum, 1) - 1)
	WriteMessage(connection, outgoing.msg)
	incoming := ReadMessage(connection)
	c.handleReply(incoming, outgoing)
	return incoming
}

func (c *Client) handleReply(incoming *ProtocolMessage, outgoing *messageDispatch) {
	if incoming.Num != outgoing.msg.Num {
		panic(errors.New("ASSERT! This should never happen unless the server is coded wrong"))
	}
	// a server error is fatal to the client, waiters wake on the error channel
	if e, isError := incoming.Data.(*MsgServerError); isError {
		panic(errors.New("Received error from server: " + string(e.ErrorMessage)))
	}
	if outgoing.returnChannel != nil {
		outgoing.returnChannel <- incoming
	}
	q := outgoing.entry
	if q == nil {
		return
	}
	// the queue's own allocate is answered before its write is sent
	c.dispatchMutex.Lock()
	defer c.dispatchMutex.Unlock() // a failed ASSERT must not keep the lock from ioHandler's recover
	switch incoming.Data.(type) {
	case *MsgServerReadBlock:
		ASSERT(q.state == blockStateNew, "ASSERT! Invalid state %d for blockQueue entry", q.state)
		q.state = blockStateRequested
	case *MsgServerAcknowledgeBlock:
		ASSERT(q.state == blockStateNew || q.state == blockStateSending, "ASSERT! Invalid state %d for blockQueue entry", q.state)
		if q.state == blockStateNew { // the server already has it, it was never sent
			atomic.AddInt32(&c.skippedBlocks, 1)
			c.Paint("-")
		}
		q.state = blockStateCompleted
	}
	c.queueChanged.Broadcast()
}

// maxInFlight is how many messages are written ahead of their replies.
const maxInFlight = 1024

// ioHandler streams outgoing messages: they are written without waiting for replies, and a reader
// matches the replies, which the server sends in order. After a reconnect the messages still waiting
// for a reply are resent in order; every client message is safe to repeat.
func (c *Client) ioHandler() {
	defer func() {
		if r := recover(); r != nil { // a panic was raised inside the goroutine
			err, ok := r.(error)
			if !ok {
				err = fmt.Errorf("%v", r)
			}
			c.dispatchMutex.Lock()
			c.stop(err)
			c.dispatchMutex.Unlock()
		}
		c.wg.Done()
	}()

	// waits for the first message, the connection may be set up after NewClient
	if _, ok := c.nextOutgoing(nil); !ok {
		return
	}
	for !c.streamConnection() {
	}
}

// nextOutgoing takes the next message, other messages before block writes, numbers it and adds it to the in-flight list.
// It returns false once the client stopped.
func (c *Client) nextOutgoing(failed chan any) (*messageDispatch, bool) {
	var outgoing *messageDispatch
	select {
	case outgoing = <-c.dispatchChannel:
	default:
		select {
		case outgoing = <-c.dispatchChannel:
		case outgoing = <-c.blockWriteChannel:
		case r := <-failed:
			panic(r)
		case <-c.errorChannel:
			return nil, false
		}
	}
	outgoing.msg.Num = uint16(atomic.AddUint32(&c.msgNum, 1) - 1)
	c.inflightMutex.Lock()
	c.inflight = append(c.inflight, outgoing)
	c.inflightMutex.Unlock()
	return outgoing, true
}

// streamConnection streams on one connection, reconnecting first if needed.
// Returns true when the client is closed, false to reconnect; a fatal error panics.
func (c *Client) streamConnection() bool {
	defer func() {
		if r := recover(); r != nil {
			c.retryOrPanic(r)
			c.dispatchMutex.Lock()
			if c.connection != nil {
				_ = c.connection.Close() // a reconnect whose handshake failed
			}
			c.connection = nil // reconnect on the next call
			c.dispatchMutex.Unlock()
		}
	}()
	if c.connection == nil {
		c.retryCount++
		Log(LogInfo, "Retrying connection in %s", c.RetryWait)
		select {
		case <-time.After(c.RetryWait):
		case <-c.closing:
			panic(errClientClosed)
		}
		Log(LogInfo, "Reconnecting to server")
		c.Connect()
	}
	connection := c.connection
	pending := make(chan struct{}, maxInFlight) // one token per message waiting for its reply
	failed := make(chan any, 1)
	exited := make(chan struct{})
	go c.readReplies(connection, pending, failed, exited)
	defer func() {
		close(pending)
		_ = connection.Close() // wakes the reader if it is reading
		<-exited
	}()
	// Messages are buffered into shared writes, and flushed before the sender waits: a reply the reader
	// waits for may belong to a buffered message.
	writer := bufio.NewWriter(connection)
	// a token is handed to the reader after each write, a full channel holds the sender back
	send := func(outgoing *messageDispatch) {
		WriteMessage(writer, outgoing.msg)
		if len(pending) == cap(pending) {
			AbortOnError(writer.Flush())
		}
		select {
		case pending <- struct{}{}:
		case r := <-failed:
			panic(r)
		}
	}

	c.inflightMutex.Lock()
	resend := slices.Clone(c.inflight)
	c.inflightMutex.Unlock()
	for _, outgoing := range resend {
		send(outgoing)
	}
	for {
		if len(c.dispatchChannel) == 0 && len(c.blockWriteChannel) == 0 { // only this goroutine drains them
			AbortOnError(writer.Flush())
		}
		outgoing, ok := c.nextOutgoing(failed)
		if !ok {
			return true
		}
		send(outgoing)
	}
}

// readReplies matches replies to the messages in flight, reading only while one is waiting, so an idle connection never times out.
func (c *Client) readReplies(connection *TimeoutConn, pending chan struct{}, failed chan any, exited chan struct{}) {
	defer close(exited) // streamConnection waits for it before returning
	defer func() {
		if r := recover(); r != nil {
			failed <- r
		}
	}()
	reader := bufio.NewReader(connection) // one read per buffer, not per field
	for range pending {
		incoming := ReadMessage(reader)
		c.inflightMutex.Lock()
		outgoing := c.inflight[0]
		c.inflightMutex.Unlock()
		c.handleReply(incoming, outgoing) // a message whose reply failed stays in flight, a reconnect resends it
		c.inflightMutex.Lock()
		c.inflight[0] = nil // the answered message, often a block write, is not kept alive by the slice
		c.inflight = c.inflight[1:]
		c.inflightMutex.Unlock()
	}
}

// retryOrPanic returns if the error lost the connection and a reconnect is allowed, otherwise it panics with it.
// A closing client never reconnects, its Goodbye ends the conversation.
func (c *Client) retryOrPanic(err any) {
	if c.ServerAddress == "" || c.isClosing() || (c.RetryMax >= 0 && c.retryCount >= c.RetryMax) {
		panic(err)
	}
	switch e := err.(type) {
	case net.Error:
		Log(LogError, e.Error())
		Log(LogInfo, "Stacktrace from panic: %s", debug.Stack())
	case error:
		if e != io.EOF {
			Log(LogError, "%v", e)
			panic(err)
		}
		Log(LogError, "Lost connection with server (%v)", e.Error())
		Log(LogInfo, "Stacktrace from panic: %s", debug.Stack())
	default:
		Log(LogError, "Unknown error in client communication")
		Log(LogError, fmt.Sprint(e))
		panic(err)
	}
}

// dispatchMessage queues a message, returnChannel (if set) receives the reply. A message it does not queue raises
// the client's error; one queued as the client stops is never sent, and Done raises the error for it.
func (c *Client) dispatchMessage(msgType uint32, msgData interface{}, returnChannel chan *ProtocolMessage, entry *blockQueueEntry) {
	if c.isClosing() {
		panic(RemoteError{errClientClosed})
	}
	select {
	case c.dispatchChannel <- &messageDispatch{msg: &ProtocolMessage{Type: msgType, Data: msgData}, returnChannel: returnChannel, entry: entry}:
	case <-c.errorChannel:
		panic(c.lastError)
	}
}

// dispatchAndWait will always return the response you were waiting for or throw a panic, so there is no need to check return values
func (c *Client) dispatchAndWait(msgType uint32, msgData interface{}) interface{} {
	waiter := make(chan *ProtocolMessage, 1)
	c.dispatchMessage(msgType, msgData, waiter, nil)
	return c.waitReply(waiter)
}

// waitReply waits for the reply of a dispatched message, see dispatchAndWait.
func (c *Client) waitReply(waiter chan *ProtocolMessage) interface{} {
	select {
	case reply := <-waiter:
		return reply.Data
	case <-c.errorChannel:
		panic(c.lastError)
	}
}

func (c *Client) GetAccountInfo() *MsgServerAccountInfo {
	r := c.dispatchAndWait(MsgTypeAccountInfo, &MsgClientAccountInfo{AccountNameH: c.AccountNameH}).(*MsgServerAccountInfo)
	return r
}
func (c *Client) ListDataset(datasetName string) *MsgServerListDataset {
	r := c.dispatchAndWait(MsgTypeListDataset, &MsgClientListDataset{AccountNameH: c.AccountNameH, DatasetName: String(datasetName)}).(*MsgServerListDataset)
	return r
}
func (c *Client) AddDatasetState(datasetName string, state DatasetState) {
	c.dispatchAndWait(MsgTypeAddDatasetState, &MsgClientAddDatasetState{AccountNameH: c.AccountNameH, DatasetName: String(datasetName), State: state})
}
func (c *Client) RemoveDatasetState(datasetName string, stateID Byte128) {
	c.dispatchAndWait(MsgTypeRemoveDatasetState, &MsgClientRemoveDatasetState{AccountNameH: c.AccountNameH, DatasetName: String(datasetName), StateID: stateID})
}

// MissingBlocks returns the blocks in blockIDs that the server does not have.
// The checks are streamed: at most maxInFlight wait for a reply, each slot is reused once its reply is read.
func (c *Client) MissingBlocks(blockIDs []Byte128) (missing []Byte128) {
	waiters := make([]chan *ProtocolMessage, min(len(blockIDs), maxInFlight))
	for i := range waiters {
		waiters[i] = make(chan *ProtocolMessage, 1)
	}
	check := func(i int) {
		switch c.waitReply(waiters[i%len(waiters)]).(type) {
		case *MsgServerReadBlock:
			missing = append(missing, blockIDs[i])
		case *MsgServerAcknowledgeBlock:
		default:
			panic(errors.New("unknown response from server"))
		}
	}
	for i, blockID := range blockIDs {
		if i >= len(waiters) {
			check(i - len(waiters))
		}
		c.dispatchMessage(MsgTypeAllocateBlock, &MsgClientAllocateBlock{BlockID: blockID}, waiters[i%len(waiters)], nil)
	}
	for i := len(blockIDs) - len(waiters); i < len(blockIDs); i++ {
		check(i)
	}
	return missing
}

func (c *Client) StoreData(dataType byte, data bytearray.ByteArray, links []Byte128) Byte128 {
	// Create a block
	block := NewHashboxBlock(dataType, data, links)
	return c.StoreBlock(block)
}

// StoreBlock is blocking if the block queue is full
func (c *Client) StoreBlock(block *HashboxBlock) Byte128 {
	c.dispatchMutex.Lock()
	var entry *blockQueueEntry
	for entry == nil {
		if c.lastError != nil {
			c.dispatchMutex.Unlock()
			block.Release()
			panic(c.lastError)
		}
		if c.blockQueueMap[block.BlockID] != nil {
			c.dispatchMutex.Unlock()
			Log(LogTrace, "Block %x already in queue", block.BlockID)
			block.Release()
			return block.BlockID
		}
		entry = c.queueBlock(block)
		if entry == nil {
			c.queueChanged.Wait()
		}
	}
	c.dispatchMutex.Unlock()
	c.dispatchMessage(MsgTypeAllocateBlock, &MsgClientAllocateBlock{BlockID: block.BlockID}, nil, entry)
	return block.BlockID
}
func (c *Client) ReadBlock(blockID Byte128) *HashboxBlock {
	b := c.dispatchAndWait(MsgTypeReadBlock, &MsgClientReadBlock{BlockID: blockID}).(*MsgServerWriteBlock)
	defer releaseOnPanic(b.Block) // corrupt data, the block is ours to free
	b.Block.UncompressData()
	return b.Block
}
func (c *Client) Commit() {
	for done := false; !done; time.Sleep(100 * time.Millisecond) {
		func() {
			done = c.Done()
		}()
	}
}

func (c *Client) Done() bool {
	c.dispatchMutex.Lock()
	defer c.dispatchMutex.Unlock()
	if c.lastError != nil {
		panic(c.lastError)
	}
	return len(c.blockQueueMap) == 0
}

// binary.BigEndian.Get and binary.BigEndian.Put  much faster than
// binary.Read and binary.Write

func (c *Client) GetStats() (tranismitted int32, skipped int32, queued int32, queuesize int64) {
	return atomic.LoadInt32(&c.transmittedBlocks), atomic.LoadInt32(&c.skippedBlocks), atomic.LoadInt32(&c.blockQueueLen), atomic.LoadInt64(&c.blockQueueSize)
}
