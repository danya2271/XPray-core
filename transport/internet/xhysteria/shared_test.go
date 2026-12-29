//go:build xhysteria_native && cgo && (linux || android)

package xhysteria

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"golang.org/x/sys/unix"
)

func testSharedBridge(t testing.TB) *sharedBridge {
	t.Helper()
	efd := func() *os.File {
		fd, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
		if err != nil {
			t.Fatal(err)
		}
		file := os.NewFile(uintptr(fd), "test-eventfd")
		if err := file.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			t.Fatal(err)
		}
		return file
	}
	b := &sharedBridge{data: make([]byte, sharedBytes), notify: efd(), wake: efd(), space: efd()}
	b.initializeOwner(nil)
	atomic.StoreUint32(b.word(56), (1<<sharedPayloadSlots)-1)
	atomic.StoreUint32(b.word(60), (1<<sharedPayloadSlots)-1)
	t.Cleanup(func() { b.close() })
	var err error
	b.notifyReader, err = newEventReader(b.notify)
	if err != nil {
		t.Fatal(err)
	}
	b.spaceReader, err = newEventReader(b.space)
	if err != nil {
		t.Fatal(err)
	}
	b.wakeWriter, err = newEventWriter(b.wake)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSharedWakeupAllocationsAndErrorRearm(t *testing.T) {
	b := testSharedBridge(t)
	if n := testing.AllocsPerRun(100, func() {
		atomic.StoreUint32(b.word(40), 0)
		if err := b.notifyRust(); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("eventfd notification allocated %.1f times", n)
	}
	b.wake.Close()
	atomic.StoreUint32(b.word(40), 0)
	if err := b.notifyRust(); err == nil {
		t.Fatal("closed wake descriptor succeeded")
	}
	if atomic.LoadUint32(b.word(40)) != 0 {
		t.Fatal("failed wake did not rearm pending")
	}
}

func TestSharedConcurrentWakeupRearming(t *testing.T) {
	b := testSharedBridge(t)
	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range 1000 {
				atomic.StoreUint32(b.word(40), 0)
				if err := b.notifyRust(); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	workers.Wait()
}

func legacyEventSignal(raw syscall.RawConn) error {
	var writeErr error
	err := raw.Control(func(fd uintptr) {
		for {
			_, _, errno := syscall.RawSyscall(syscall.SYS_WRITE, fd, uintptr(unsafe.Pointer(&eventfdSignal[0])), uintptr(len(eventfdSignal)))
			if errno == unix.EINTR {
				continue
			}
			if errno != 0 && errno != unix.EAGAIN {
				writeErr = errno
			}
			break
		}
	})
	if err != nil {
		return err
	}
	return writeErr
}

func BenchmarkEventSignal(b *testing.B) {
	for _, cached := range []bool{false, true} {
		name := "legacy"
		if cached {
			name = "reused"
		}
		b.Run(name, func(b *testing.B) {
			fd, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
			if err != nil {
				b.Fatal(err)
			}
			file := os.NewFile(uintptr(fd), "benchmark-eventfd")
			defer file.Close()
			writer, err := newEventWriter(file)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				var err error
				if cached {
					err = writer.write()
				} else {
					err = legacyEventSignal(writer.raw)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSharedBridgeBatchWraparoundAndWakeups(t *testing.T) {
	b := testSharedBridge(t)
	// The producer/consumer are Go goroutines here so -race can audit the
	// release/acquire protocol that Rust uses on the opposite side of the ABI.
	initial := ^uint32(0) - 7
	for _, offset := range []int{64, 128, 192, 256} {
		atomic.StoreUint32(b.word(offset), initial)
	}
	const frames = 4096
	result := make(chan error, 1)
	payload := bytes.Repeat([]byte("shared-bridge"), 127)
	go func() {
		for id := uint64(0); id < frames; {
			tail := atomic.LoadUint32(b.word(128))
			if atomic.LoadUint32(b.word(64)) == tail {
				var value [8]byte
				if _, err := io.ReadFull(b.wake, value[:]); err != nil {
					result <- err
					return
				}
				atomic.SwapUint32(b.word(40), 0)
				continue
			}
			offset := sharedHeader + int(tail&(sharedCapacity-1))*sharedStride
			d := b.data[offset:]
			contents := d[16 : 16+len(payload)]
			kind := binary.LittleEndian.Uint32(d)
			leased := kind&sharedPayloadFlag != 0
			slot := int(kind >> 16)
			if leased {
				offset := sharedRingBytes + slot*sharedPayloadSize
				contents = b.data[offset : offset+len(payload)]
			}
			if binary.LittleEndian.Uint64(d[8:]) != id || !bytes.Equal(contents, payload) {
				result <- io.ErrUnexpectedEOF
				return
			}
			atomic.StoreUint32(b.word(128), tail+1)
			if leased {
				atomic.OrUint32(b.word(56), 1<<slot)
			}
			if atomic.SwapUint32(b.word(52), 0) != 0 && atomic.SwapUint32(b.word(44), 1) == 0 {
				if _, err := b.space.Write(eventfdSignal[:]); err != nil {
					result <- err
					return
				}
			}
			// Mirror the frame into the RX ring, respecting consumer ownership.
			for {
				head := atomic.LoadUint32(b.word(192))
				if head-atomic.LoadUint32(b.word(256)) < sharedCapacity {
					offset := sharedHeader + sharedCapacity*sharedStride + int(head&(sharedCapacity-1))*sharedStride
					d := b.data[offset:]
					binary.LittleEndian.PutUint32(d, uint32(dataFrame))
					binary.LittleEndian.PutUint32(d[4:], uint32(len(payload)))
					binary.LittleEndian.PutUint64(d[8:], id)
					copy(d[16:], payload)
					atomic.StoreUint32(b.word(192), head+1)
					break
				}
				atomic.StoreUint32(b.word(48), 1)
				if atomic.LoadUint32(b.word(192))-atomic.LoadUint32(b.word(256)) < sharedCapacity {
					continue
				}
				var value [8]byte
				if _, err := io.ReadFull(b.wake, value[:]); err != nil {
					result <- err
					return
				}
				atomic.SwapUint32(b.word(40), 0)
			}
			var value [8]byte
			binary.LittleEndian.PutUint64(value[:], 1)
			if _, err := b.notify.Write(value[:]); err != nil {
				result <- err
				return
			}
			id++
		}
		result <- nil
	}()
	writer := make(chan error, 1)
	go func() {
		for id := 0; id < frames; {
			batch := make([]frame, min(32, frames-id))
			for i := range batch {
				batch[i] = frame{kind: dataFrame, id: uint64(id + i), data: payload}
			}
			if err := b.writeBatch(batch); err != nil {
				writer <- err
				return
			}
			id += len(batch)
		}
		writer <- nil
	}()
	for id := 0; id < frames; id++ {
		f, err := b.read()
		if err != nil {
			t.Fatal(err)
		}
		if f.id != uint64(id) || !bytes.Equal(f.data, payload) {
			t.Fatal("shared frame changed")
		}
		f.release()
	}
	if err := <-writer; err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestSharedBridgeEventSpaceWakesOnlyAWaitingWriter(t *testing.T) {
	bridge := testSharedBridge(t)
	publish := func(index uint32) {
		offset := sharedHeader + sharedCapacity*sharedStride + int(index&(sharedCapacity-1))*sharedStride
		binary.LittleEndian.PutUint32(bridge.data[offset:], uint32(dataFrame))
		binary.LittleEndian.PutUint64(bridge.data[offset+8:], uint64(index))
		atomic.StoreUint32(bridge.word(192), index+1)
	}
	publish(0)
	first, err := bridge.read()
	if err != nil {
		t.Fatal(err)
	}
	first.release()
	if atomic.LoadUint32(bridge.word(40)) != 0 {
		t.Fatal("uncontended event read woke the native worker")
	}
	atomic.StoreUint32(bridge.word(48), 1)
	publish(1)
	second, err := bridge.read()
	if err != nil {
		t.Fatal(err)
	}
	second.release()
	if atomic.LoadUint32(bridge.word(48)) != 0 || atomic.LoadUint32(bridge.word(40)) != 1 {
		t.Fatal("event read failed to wake its waiting writer")
	}
}

func TestSharedBridgeFullCommandRingArmsWriter(t *testing.T) {
	bridge := testSharedBridge(t)
	atomic.StoreUint32(bridge.word(64), sharedCapacity)
	count, err := bridge.tryWriteBatch([]frame{{kind: dataFrame, id: 7}})
	if err != nil || count != 0 || atomic.LoadUint32(bridge.word(52)) != 1 {
		t.Fatalf("full command ring did not arm its writer: count=%d err=%v", count, err)
	}
	atomic.StoreUint32(bridge.word(128), 1)
	count, err = bridge.tryWriteBatch([]frame{{kind: dataFrame, id: 7}})
	if err != nil || count != 1 {
		t.Fatalf("writer did not observe newly freed space: count=%d err=%v", count, err)
	}
}

func TestSharedBridgeCreditPayloadSurvivesSlotReuse(t *testing.T) {
	bridge := testSharedBridge(t)
	offset := sharedHeader + sharedCapacity*sharedStride
	binary.LittleEndian.PutUint32(bridge.data[offset:], uint32(writableFrame))
	binary.LittleEndian.PutUint32(bridge.data[offset+4:], 1)
	bridge.data[offset+16] = 4
	atomic.StoreUint32(bridge.word(192), 1)
	value, err := bridge.read()
	if err != nil {
		t.Fatal(err)
	}
	defer value.release()
	bridge.data[offset+16] = 7
	if value.storage != nil || !bytes.Equal(value.data, []byte{4}) {
		t.Fatal("credit payload retained ring storage or allocated a forwarding buffer")
	}
}

func TestSharedBridgeRawReadHonorsDeadlineAndRecovers(t *testing.T) {
	bridge := testSharedBridge(t)
	if err := bridge.setReadDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := bridge.read(); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("empty event ring ignored its read deadline: %v", err)
	}
	if err := bridge.setReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	offset := sharedHeader + sharedCapacity*sharedStride
	binary.LittleEndian.PutUint32(bridge.data[offset:], uint32(dataFrame))
	atomic.StoreUint32(bridge.word(192), 1)
	value, err := bridge.read()
	value.release()
	if err != nil {
		t.Fatalf("deadline change did not restore reads: %v", err)
	}
}

func TestSharedBridgeCloseWakesFullWriterAndEmptyReader(t *testing.T) {
	for _, write := range []bool{false, true} {
		b := testSharedBridge(t)
		if write {
			atomic.StoreUint32(b.word(64), sharedCapacity)
		}
		result := make(chan error, 1)
		go func() {
			if write {
				result <- b.writeBatch([]frame{{kind: dataFrame, data: []byte("blocked")}})
			} else {
				f, err := b.read()
				f.release()
				result <- err
			}
		}()
		b.close()
		select {
		case err := <-result:
			if err == nil {
				t.Fatal("blocked operation succeeded after close")
			}
		case <-time.After(time.Second):
			t.Fatal("shared bridge close lost a wake")
		}
	}
}

func TestSharedBridgeFullCommandRingDoesNotBlockIncomingPayload(t *testing.T) {
	b := testSharedBridge(t)
	atomic.StoreUint32(b.word(64), sharedCapacity)
	written := make(chan error, 1)
	go func() {
		written <- b.writeBatch([]frame{{kind: dataFrame, id: 7, data: []byte("outgoing")}})
	}()
	offset := sharedHeader + sharedCapacity*sharedStride
	d := b.data[offset:]
	binary.LittleEndian.PutUint32(d, uint32(dataFrame))
	binary.LittleEndian.PutUint32(d[4:], 8)
	copy(d[16:], "incoming")
	atomic.StoreUint32(b.word(192), 1)
	if _, err := b.notify.Write(eventfdSignal[:]); err != nil {
		t.Fatal(err)
	}
	f, err := b.read()
	if err != nil {
		t.Fatal(err)
	}
	if string(f.data) != "incoming" {
		f.release()
		t.Fatal("blocked writer stalled or corrupted incoming payload")
	}
	f.release()
	select {
	case err := <-written:
		t.Fatalf("writer escaped the full ring: %v", err)
	default:
	}
	atomic.StoreUint32(b.word(128), sharedCapacity)
	if _, err := b.space.Write(eventfdSignal[:]); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-written:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("writer lost the space notification")
	}
}

func TestReadMultiBufferOwnsCopiedStorageAfterSharedRingReuse(t *testing.T) {
	b := testSharedBridge(t)
	offset := sharedHeader + sharedCapacity*sharedStride
	d := b.data[offset:]
	binary.LittleEndian.PutUint32(d, uint32(dataFrame))
	binary.LittleEndian.PutUint32(d[4:], 4)
	copy(d[16:], "test")
	atomic.StoreUint32(b.word(192), 1)
	f, err := b.read()
	if err != nil {
		t.Fatal(err)
	}
	// Simulate immediate slot reuse, before Xray consumes/releases its buffer.
	copy(d[16:], "xxxx")
	e := &Engine{done: make(chan struct{}), out: make(chan frame, 16)}
	c := newConn(e, 1, xnet.Destination{Network: xnet.Network_TCP}, nil)
	c.in <- f
	mb, err := c.ReadMultiBuffer()
	if err != nil {
		t.Fatal(err)
	}
	defer buf.ReleaseMulti(mb)
	if string(mb[0].Bytes()) != "test" {
		t.Fatal("native arena escaped into an Xray buffer")
	}
}

func TestDirectAndQueuedPublicationsPreserveDataFINOrder(t *testing.T) {
	b := testSharedBridge(t)
	e := &Engine{bridge: b, done: make(chan struct{}), out: make(chan frame, 128), flows: make(map[uint64]*Conn)}
	e.wg.Add(1)
	go e.writeLoop()
	defer e.Close()
	const producers, messages = 8, 512
	result := make(chan error, 1)
	go func() {
		sequences := [producers]uint32{}
		finished := [producers]bool{}
		for received := 0; received < producers*(messages+1); {
			tail := atomic.LoadUint32(b.word(128))
			if atomic.LoadUint32(b.word(64)) == tail {
				var value [8]byte
				if _, err := io.ReadFull(b.wake, value[:]); err != nil {
					result <- err
					return
				}
				atomic.SwapUint32(b.word(40), 0)
				continue
			}
			d := b.data[sharedHeader+int(tail&(sharedCapacity-1))*sharedStride:]
			encoded := binary.LittleEndian.Uint32(d)
			kind, id := byte(encoded), binary.LittleEndian.Uint64(d[8:])
			payload := d[16:]
			leased := encoded&sharedPayloadFlag != 0
			slot := int(encoded >> 16)
			if leased {
				payload = b.data[sharedRingBytes+slot*sharedPayloadSize:]
			}
			if id >= producers || finished[id] {
				result <- io.ErrUnexpectedEOF
				return
			}
			if kind == finFrame {
				if sequences[id] != messages {
					result <- io.ErrUnexpectedEOF
					return
				}
				finished[id] = true
			} else if kind != dataFrame || binary.BigEndian.Uint32(payload) != sequences[id] {
				result <- io.ErrUnexpectedEOF
				return
			} else {
				sequences[id]++
			}
			atomic.StoreUint32(b.word(128), tail+1)
			if leased {
				atomic.OrUint32(b.word(56), 1<<slot)
			}
			if _, err := b.space.Write(eventfdSignal[:]); err != nil {
				result <- err
				return
			}
			received++
		}
		result <- nil
	}()
	var writers sync.WaitGroup
	for id := range uint64(producers) {
		writers.Go(func() {
			for sequence := range uint32(messages) {
				payload := make([]byte, 4)
				binary.BigEndian.PutUint32(payload, sequence)
				if err := e.send(frame{kind: dataFrame, id: id, data: payload}, time.Now().Add(5*time.Second)); err != nil {
					t.Error(err)
					return
				}
			}
			if err := e.send(frame{kind: finFrame, id: id}, time.Now().Add(5*time.Second)); err != nil {
				t.Error(err)
			}
		})
	}
	writers.Wait()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	e.Close()
	if e.queued.Load() != 0 {
		t.Fatalf("publication reservations leaked: %d", e.queued.Load())
	}
}

func TestQueuedReservationNotifiesRustOnlyAfterPublication(t *testing.T) {
	b := testSharedBridge(t)
	e := &Engine{bridge: b, done: make(chan struct{}), out: make(chan frame, 1)}
	// An earlier unpublished frame forces the queue path despite ring space.
	e.queued.Store(1)
	message := frame{kind: dataFrame, id: 7, data: []byte("queued")}
	direct, err := e.prepareFrame(&message)
	if direct || err != nil {
		t.Fatalf("prepare: direct=%t err=%v", direct, err)
	}
	if atomic.LoadUint32(b.word(40)) != 0 || atomic.LoadUint32(b.word(64)) != 0 {
		t.Fatal("unpublished reservation woke Rust or advanced the ring")
	}
	if err := b.writeBatch([]frame{message}); err != nil {
		t.Fatal(err)
	}
	if atomic.LoadUint32(b.word(40)) != 1 || atomic.LoadUint32(b.word(64)) != 1 {
		t.Fatal("published frame did not notify Rust")
	}
	message.release()
	e.queued.Add(-2)
}

func TestSharedPayloadBufferSurvivesEngineCloseAndDescriptorReuse(t *testing.T) {
	bridge := testSharedBridge(t)
	atomic.AndUint32(bridge.word(60), ^uint32(1))
	offset := sharedRingBytes + sharedPayloadSlots*sharedPayloadSize
	copy(bridge.data[offset:], "owned payload")
	descriptor := bridge.data[sharedHeader+sharedCapacity*sharedStride:]
	binary.LittleEndian.PutUint32(descriptor, uint32(dataFrame)|sharedPayloadFlag)
	binary.LittleEndian.PutUint32(descriptor[4:], 13)
	atomic.StoreUint32(bridge.word(192), 1)
	value, err := bridge.read()
	if err != nil {
		t.Fatal(err)
	}
	if &value.data[0] != &bridge.data[offset] {
		t.Fatal("shared receive payload was copied")
	}
	clear(descriptor[:16+13])
	engine := &Engine{bridge: bridge, done: make(chan struct{}), out: make(chan frame, 16), flows: make(map[uint64]*Conn)}
	connection := newConn(engine, 1, xnet.Destination{Network: xnet.Network_TCP}, nil)
	connection.in <- value
	prefix := make([]byte, 6)
	if _, err := connection.Read(prefix); err != nil || string(prefix) != "owned " {
		t.Fatalf("partial read=%q err=%v", prefix, err)
	}
	buffers, err := connection.ReadMultiBuffer()
	if err != nil {
		t.Fatal(err)
	}
	engine.Close()
	if string(buffers[0].Bytes()) != "payload" || &buffers[0].Bytes()[0] != &bridge.data[offset+6] {
		t.Fatal("leased buffer lost its payload during shutdown")
	}
	if atomic.LoadUint32(bridge.word(60))&1 != 0 || bridge.owner.refs.Load() != 1 {
		t.Fatal("payload slot released before the reader finished")
	}
	buf.ReleaseMulti(buffers)
	if atomic.LoadUint32(bridge.word(60))&1 == 0 || bridge.owner.refs.Load() != 0 {
		t.Fatal("payload owner was not released")
	}
}

func TestSharedPayloadMetadataReuseAllocatesNothing(t *testing.T) {
	b := testSharedBridge(t)
	var first *buf.Buffer
	if n := testing.AllocsPerRun(100, func() {
		head := atomic.LoadUint32(b.word(192))
		atomic.AndUint32(b.word(60), ^uint32(1))
		d := b.data[sharedHeader+sharedCapacity*sharedStride+int(head&(sharedCapacity-1))*sharedStride:]
		binary.LittleEndian.PutUint32(d, uint32(dataFrame)|sharedPayloadFlag)
		binary.LittleEndian.PutUint32(d[4:], 1)
		b.data[sharedRingBytes+sharedPayloadSlots*sharedPayloadSize] = byte(head)
		atomic.StoreUint32(b.word(192), head+1)
		f, err := b.read()
		if err != nil || f.storage == nil || f.data[0] != byte(head) {
			t.Fatal("reused payload changed")
		}
		if first == nil {
			first = f.storage
		} else if f.storage != first {
			t.Fatal("slot metadata was replaced")
		}
		f.release()
	}); n != 0 {
		t.Fatalf("reused payload allocated %.1f times", n)
	}
	if b.owner.refs.Load() != 1 || atomic.LoadUint32(b.word(60)) != (1<<sharedPayloadSlots)-1 {
		t.Fatal("payload metadata reuse retained an owner or slot")
	}
}

func TestSharedPayloadMetadataConcurrentReuse(t *testing.T) {
	b := testSharedBridge(t)
	const count = 2000
	var producer sync.WaitGroup
	producer.Go(func() {
		for head := uint32(0); head < count; head++ {
			for atomic.LoadUint32(b.word(60))&1 == 0 {
				if atomic.LoadUint32(b.word(32)) != 0 {
					return
				}
				runtime.Gosched()
			}
			atomic.AndUint32(b.word(60), ^uint32(1))
			d := b.data[sharedHeader+sharedCapacity*sharedStride+int(head&(sharedCapacity-1))*sharedStride:]
			binary.LittleEndian.PutUint32(d, uint32(datagramFrame)|sharedPayloadFlag)
			binary.LittleEndian.PutUint32(d[4:], 1)
			b.data[sharedRingBytes+sharedPayloadSlots*sharedPayloadSize] = byte(head)
			atomic.StoreUint32(b.word(192), head+1)
			if _, err := b.notify.Write(eventfdSignal[:]); err != nil {
				t.Error(err)
				return
			}
		}
	})
	target := xnet.UDPDestination(xnet.LocalHostIP, 53)
	for head := uint32(0); head < count; head++ {
		f, err := b.read()
		if err != nil {
			t.Fatal(err)
		}
		if f.data[0] != byte(head) || f.storage.UDP != nil {
			t.Fatal("reused payload or UDP metadata changed")
		}
		f.storage.UDP = &target
		f.release()
	}
	producer.Wait()
}

func TestSharedPayloadMetadataRejectsDuplicateLiveLease(t *testing.T) {
	b := testSharedBridge(t)
	atomic.AndUint32(b.word(60), ^uint32(1))
	b.data[sharedRingBytes+sharedPayloadSlots*sharedPayloadSize] = 7
	for index := range 2 {
		d := b.data[sharedHeader+sharedCapacity*sharedStride+index*sharedStride:]
		binary.LittleEndian.PutUint32(d, uint32(dataFrame)|sharedPayloadFlag)
		binary.LittleEndian.PutUint32(d[4:], 1)
	}
	atomic.StoreUint32(b.word(192), 2)
	first, err := b.read()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.read(); err == nil {
		t.Fatal("duplicate live payload lease succeeded")
	}
	if first.storage.Bytes()[0] != 7 || b.owner.refs.Load() != 2 {
		t.Fatal("rejected duplicate modified the live lease or retained another owner")
	}
	first.release()
	if b.owner.refs.Load() != 1 {
		t.Fatal("live lease did not release its owner")
	}
}

func TestSharedBorrowedWriteAndVectoredPartsCopyOnlyIntoDestination(t *testing.T) {
	bridge := testSharedBridge(t)
	engine := &Engine{bridge: bridge, done: make(chan struct{}), out: make(chan frame, 16), flows: make(map[uint64]*Conn)}
	connection := newConn(engine, 1, xnet.Destination{Network: xnet.Network_TCP}, nil)
	payload := []byte("direct write")
	if _, err := connection.Write(payload); err != nil {
		t.Fatal(err)
	}
	clear(payload)
	if string(bridge.data[sharedRingBytes:sharedRingBytes+12]) != "direct write" {
		t.Fatal("borrowed write retained caller memory")
	}
	parts := buf.MultiBuffer{buf.FromBytes([]byte("first")), buf.FromBytes([]byte("second"))}
	if err := connection.WriteMultiBuffer(parts); err != nil {
		t.Fatal(err)
	}
	descriptor := bridge.data[sharedHeader+sharedStride:]
	slot := int(binary.LittleEndian.Uint32(descriptor) >> 16)
	offset := sharedRingBytes + slot*sharedPayloadSize
	if string(bridge.data[offset:offset+11]) != "firstsecond" || parts[0] != nil || parts[1] != nil {
		t.Fatal("vectored ownership or payload was lost")
	}
	large := bytes.Repeat([]byte{0xa7}, 2*sharedPayloadSize+1)
	buffers := buf.MultiBuffer{buf.FromBytes(large)}
	if err := connection.WriteMultiBuffer(buffers); err != nil {
		t.Fatal(err)
	}
	if atomic.LoadUint32(bridge.word(64)) != 5 || buffers[0] != nil {
		t.Fatal("oversized buffer did not split into bounded frames")
	}
	for index, size := range []int{sharedPayloadSize, sharedPayloadSize, 1} {
		descriptor := bridge.data[sharedHeader+(index+2)*sharedStride:]
		slot := int(binary.LittleEndian.Uint32(descriptor) >> 16)
		offset := sharedRingBytes + slot*sharedPayloadSize
		if int(binary.LittleEndian.Uint32(descriptor[4:])) != size || !bytes.Equal(bridge.data[offset:offset+size], large[index*sharedPayloadSize:index*sharedPayloadSize+size]) {
			t.Fatal("split payload changed")
		}
	}
	udp := newConn(engine, 2, xnet.UDPDestination(xnet.LocalHostIP, 53), nil)
	datagram := buf.MultiBuffer{buf.FromBytes([]byte("UDP payload"))}
	if err := udp.WriteMultiBuffer(datagram); err != nil {
		t.Fatal(err)
	}
	descriptor = bridge.data[sharedHeader+5*sharedStride:]
	slot = int(binary.LittleEndian.Uint32(descriptor) >> 16)
	offset = sharedRingBytes + slot*sharedPayloadSize
	size := int(binary.LittleEndian.Uint32(descriptor[4:]))
	address, contents, err := decodeAddress(bridge.data[offset : offset+size])
	if err != nil || string(address) != udp.targetAddress || string(contents) != "UDP payload" || datagram[0] != nil {
		t.Fatalf("vectored UDP changed: %q %q %v", address, contents, err)
	}
}

func TestSharedQueuedUDPWritePreservesAddressAndReleasesPayload(t *testing.T) {
	bridge := testSharedBridge(t)
	engine := &Engine{bridge: bridge, done: make(chan struct{}), out: make(chan frame, 16)}
	connection := newConn(engine, 1, xnet.UDPDestination(xnet.LocalHostIP, 53), nil)
	atomic.StoreUint32(bridge.word(64), sharedCapacity)
	var releases int
	payload := buf.FromBytesWithRelease([]byte("queued UDP"), func() { releases++ })
	target := xnet.UDPDestination(xnet.LocalHostIP, 5353)
	payload.UDP = &target
	datagram := buf.MultiBuffer{payload}
	if err := connection.WriteMultiBuffer(datagram); err != nil {
		t.Fatal(err)
	}
	queued := <-engine.out
	if datagram[0] != nil || releases != 0 {
		t.Fatal("UDP payload ownership was not transferred to the queue")
	}
	atomic.StoreUint32(bridge.word(128), sharedCapacity)
	if err := bridge.writeBatch([]frame{queued}); err != nil {
		t.Fatal(err)
	}
	queued.release()
	descriptor := bridge.data[sharedHeader:]
	slot := int(binary.LittleEndian.Uint32(descriptor) >> 16)
	size := int(binary.LittleEndian.Uint32(descriptor[4:]))
	offset := sharedRingBytes + slot*sharedPayloadSize
	address, contents, err := decodeAddress(bridge.data[offset : offset+size])
	if err != nil || string(address) != target.NetAddr() || string(contents) != "queued UDP" || releases != 1 {
		t.Fatalf("queued UDP changed: %q %q %v, releases=%d", address, contents, err, releases)
	}
}

func TestSharedQueuedBorrowedWriteTakesSnapshotAndReleasesOnClose(t *testing.T) {
	bridge := testSharedBridge(t)
	engine := &Engine{bridge: bridge, done: make(chan struct{}), out: make(chan frame, 16), flows: make(map[uint64]*Conn)}
	connection := newConn(engine, 1, xnet.TCPDestination(xnet.LocalHostIP, 80), nil)
	atomic.StoreUint32(bridge.word(64), sharedCapacity)
	payload := []byte("queued snapshot")
	if _, err := connection.Write(payload); err != nil {
		t.Fatal(err)
	}
	clear(payload)
	queued := <-engine.out
	if queued.borrowed || queued.storage == nil || string(queued.data) != "queued snapshot" {
		t.Fatal("queued write retained caller memory")
	}
	engine.out <- queued
	engine.Close()
	if queued.storage.Bytes() != nil || engine.queued.Load() != 0 {
		t.Fatal("queued write was not released on close")
	}
}

func TestSharedQueuedVectoredWriteRetainsIndependentPointers(t *testing.T) {
	bridge := testSharedBridge(t)
	engine := &Engine{bridge: bridge, done: make(chan struct{}), out: make(chan frame, 16), flows: make(map[uint64]*Conn)}
	connection := newConn(engine, 1, xnet.TCPDestination(xnet.LocalHostIP, 80), nil)
	atomic.StoreUint32(bridge.word(64), sharedCapacity)
	var released atomic.Int32
	parts := buf.MultiBuffer{
		buf.FromBytesWithRelease([]byte("first"), func() { released.Add(1) }),
		buf.FromBytesWithRelease([]byte("second"), func() { released.Add(1) }),
	}
	if err := connection.WriteMultiBuffer(parts); err != nil {
		t.Fatal(err)
	}
	queued := <-engine.out
	if queued.borrowed || len(queued.parts) != 2 || parts[0] != nil || parts[1] != nil || released.Load() != 0 {
		t.Fatal("queued vector lost ownership")
	}
	parts[0] = buf.FromBytes([]byte("replacement"))
	defer buf.ReleaseMulti(parts)
	if string(queued.parts[0].Bytes()) != "first" || string(queued.parts[1].Bytes()) != "second" {
		t.Fatal("queued vector retained caller's pointer array")
	}
	engine.out <- queued
	engine.Close()
	if released.Load() != 2 || engine.queued.Load() != 0 {
		t.Fatal("queued vector was not released exactly once")
	}
}

func TestSharedVectoredWriteFailureReleasesOnce(t *testing.T) {
	for _, full := range []bool{false, true} {
		t.Run(fmt.Sprint(full), func(t *testing.T) {
			bridge := testSharedBridge(t)
			engine := &Engine{bridge: bridge, done: make(chan struct{}), out: make(chan frame), flows: make(map[uint64]*Conn)}
			connection := newConn(engine, 1, xnet.TCPDestination(xnet.LocalHostIP, 80), nil)
			if full {
				atomic.StoreUint32(bridge.word(64), sharedCapacity)
				connection.SetWriteDeadline(time.Now().Add(10 * time.Millisecond))
			} else {
				atomic.StoreUint32(bridge.word(32), 1)
			}
			var released atomic.Int32
			parts := buf.MultiBuffer{
				buf.FromBytesWithRelease([]byte("first"), func() { released.Add(1) }),
				buf.FromBytesWithRelease([]byte("second"), func() { released.Add(1) }),
			}
			if err := connection.WriteMultiBuffer(parts); err == nil {
				t.Fatal("failed bridge write succeeded")
			}
			if released.Load() != 2 || parts[0] != nil || parts[1] != nil || engine.queued.Load() != 0 {
				t.Fatal("failed vector publication lost ownership")
			}
			engine.Close()
		})
	}
}

func TestSharedPayloadPoolFallbackAndMalformedLease(t *testing.T) {
	bridge := testSharedBridge(t)
	atomic.StoreUint32(bridge.word(56), 0)
	if count, err := bridge.tryWriteBatch([]frame{{kind: dataFrame, id: 1, data: []byte("fallback")}, {kind: finFrame, id: 2}}); count != 2 || err != nil {
		t.Fatalf("exhausted pool blocked other frames: %d %v", count, err)
	}
	descriptor := bridge.data[sharedHeader:]
	if binary.LittleEndian.Uint32(descriptor) != uint32(dataFrame) || string(descriptor[16:24]) != "fallback" {
		t.Fatal("fallback payload changed")
	}
	for _, kind := range []uint32{uint32(dataFrame) | sharedPayloadFlag, uint32(dataFrame) | sharedPayloadFlag | sharedPayloadSlots<<16, uint32(dataFrame) | 1<<9} {
		descriptor := bridge.data[sharedHeader+sharedCapacity*sharedStride:]
		binary.LittleEndian.PutUint32(descriptor, kind)
		binary.LittleEndian.PutUint32(descriptor[4:], 1)
		atomic.StoreUint32(bridge.word(192), 1)
		if value, err := bridge.read(); err == nil {
			value.release()
			t.Fatalf("accepted invalid lease %#x", kind)
		}
	}
}

// Simulate the consumer advancing the ring and granting one credit per datagram.
func BenchmarkSharedUDPTarget(b *testing.B) {
	bridge := testSharedBridge(b)
	e := &Engine{done: make(chan struct{}), out: make(chan frame, 1), bridge: bridge}
	target := xnet.UDPDestination(xnet.ParseAddress("192.0.2.1"), 443)
	c := newConn(e, 1, target, nil)
	payload := make([]byte, 1200)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	for b.Loop() {
		packet := buf.FromBytes(payload)
		packet.UDP = &target
		if err := c.WriteMultiBuffer(buf.MultiBuffer{packet}); err != nil {
			b.Fatal(err)
		}
		atomic.StoreUint32(bridge.word(128), atomic.LoadUint32(bridge.word(64)))
		c.writeCredit <- struct{}{}
	}
}
