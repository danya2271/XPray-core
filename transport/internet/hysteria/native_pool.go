//go:build xhysteria_native && cgo && (linux || android)

package hysteria

import (
	"context"
	"errors"
	stdnet "net"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	native "github.com/xtls/xray-core/transport/internet/xhysteria"
)

const nativePoolIdle = 30 * time.Second
const nativeSessionFlows = 64
const nativeGlobalSessions = 16

var nativeSessionSlots atomic.Int32

type nativePoolKey struct {
	instance *dialer
	settings *internet.MemoryStreamConfig
	dest     net.Destination
	limit    int
	bridge   string
}

type nativeSession struct {
	engine *native.Engine
	users  int
	idle   time.Time
}

type nativePool struct {
	mu         sync.Mutex
	key        nativePoolKey
	sessions   []*nativeSession
	closed     bool
	used       time.Time
	changed    chan struct{}
	creating   int
	owner      *nativePools
	timer      *time.Timer
	stopCancel func() bool
}

type nativePools struct {
	sync.Mutex
	entries map[nativePoolKey]*nativePool
}

var pooledNative = nativePools{entries: make(map[nativePoolKey]*nativePool)}

func nativePoolLimit(config native.Config) (int, error) {
	limit := 2
	if config.ProcessWorkers > 4 || runtime.GOMAXPROCS(0) >= 8 {
		limit = max(2, min(8, int(config.ProcessWorkers)))
	}
	if value := os.Getenv("XRAY_HYSTERIA_POOL_SIZE"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 0 || n > 8 {
			return 0, errors.New("XRAY_HYSTERIA_POOL_SIZE must be 0..8")
		}
		limit = n
	}
	// Fixed negotiated rates belong to one QUIC connection. Do not multiply a
	// user's Brutal bandwidth allowance by the number of pool shards.
	// An advertised RX rate can enable server-side Brutal even with local BBR.
	fixedTX := (config.Congestion == "" || config.Congestion == "brutal" || config.Congestion == "force-brutal") && config.TxBPS != 0
	if limit > 1 && (fixedTX || config.RxBPS != 0) {
		limit = 1
	}
	return limit, nil
}

func (m *nativePools) get(key nativePoolKey) *nativePool {
	m.Lock()
	defer m.Unlock()
	if pool := m.entries[key]; pool != nil {
		return pool
	}
	pool := &nativePool{key: key, owner: m, used: time.Now()}
	m.entries[key] = pool
	pool.scheduleCleanup()
	if key.instance != nil {
		pool.stopCancel = context.AfterFunc(key.instance.ctx, pool.cleanup)
	}
	return pool
}

// Called under p.mu (or before publishing the pool). No periodic wakeups
// while all sessions are busy, and no timer at all after the pool is gone.
func (p *nativePool) scheduleCleanup() {
	if p.timer == nil && !p.closed {
		p.timer = time.AfterFunc(nativePoolIdle, p.cleanup)
	}
}

func (p *nativePool) notifyLocked() {
	if p.changed != nil {
		close(p.changed)
		p.changed = nil
	}
}

func (p *nativePool) cleanup() {
	m := p.owner
	m.Lock()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		m.Unlock()
		return
	}
	now := time.Now()
	stopped := p.key.instance != nil && !p.key.instance.IsRunning()
	var next time.Time
	var expired []*native.Engine
	kept := p.sessions[:0]
	for _, session := range p.sessions {
		deadline := session.idle.Add(nativePoolIdle)
		if stopped || session.users == 0 && !now.Before(deadline) {
			expired = append(expired, session.engine)
			continue
		}
		if session.users == 0 && (next.IsZero() || deadline.Before(next)) {
			next = deadline
		}
		kept = append(kept, session)
	}
	clear(p.sessions[len(kept):])
	p.sessions = kept
	if len(kept) == 0 && p.creating == 0 {
		next = p.used.Add(nativePoolIdle)
	}
	if stopped || (!next.IsZero() && !now.Before(next)) {
		p.closed = true
		delete(m.entries, p.key)
		if p.stopCancel != nil {
			p.stopCancel()
		}
	}
	if p.closed || len(expired) != 0 {
		p.notifyLocked()
	}
	if p.closed || next.IsZero() {
		if p.timer != nil {
			p.timer.Stop()
			p.timer = nil
		}
	} else {
		p.timer.Reset(time.Until(next))
	}
	p.mu.Unlock()
	m.Unlock()
	for _, engine := range expired {
		engine.Close()
	}
}

func (p *nativePool) open(ctx context.Context, target net.Destination, create func(context.Context) (*native.Engine, error)) (*pooledNativeConn, error) {
	ctx, cancel := context.WithTimeout(ctx, native.StartupTimeout)
	defer cancel()
retry:
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, stdnet.ErrClosed
	}
	p.used = time.Now()
	var selected *nativeSession
	for _, session := range p.sessions {
		select {
		case <-session.engine.Done():
			continue
		default:
		}
		if session.users < nativeSessionFlows && (selected == nil || session.users < selected.users) {
			selected = session
		}
	}
	grow := (selected == nil || selected.users != 0) && len(p.sessions)+p.creating < p.key.limit
	if grow && nativeSessionSlots.Add(1) > nativeGlobalSessions {
		nativeSessionSlots.Add(-1)
		if selected == nil {
			p.mu.Unlock()
			return nil, errors.New("native global session budget reached (16 sessions)")
		}
		// The global budget limits new sessions, not streams on existing ones.
		grow = false
	}
	if grow {
		p.creating++
		p.mu.Unlock()
		engine, err := create(ctx)
		p.mu.Lock()
		p.creating--
		p.notifyLocked()
		if err != nil {
			p.scheduleCleanup()
			nativeSessionSlots.Add(-1)
			p.mu.Unlock()
			return nil, err
		}
		if p.closed || p.key.instance != nil && !p.key.instance.IsRunning() {
			p.mu.Unlock()
			engine.Close()
			nativeSessionSlots.Add(-1)
			return nil, stdnet.ErrClosed
		}
		selected = &nativeSession{engine: engine}
		p.sessions = append(p.sessions, selected)
		// A closed bridge must be joined even if no more dials occur.
		go func() {
			<-engine.Done()
			engine.Close()
			nativeSessionSlots.Add(-1)
			p.mu.Lock()
			for i, session := range p.sessions {
				if session.engine == engine {
					p.sessions = slices.Delete(p.sessions, i, i+1)
					p.scheduleCleanup()
					p.notifyLocked()
					break
				}
			}
			p.mu.Unlock()
		}()
	}
	if selected == nil {
		if p.changed == nil {
			p.changed = make(chan struct{})
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
			goto retry
		}
	}
	selected.users++
	p.mu.Unlock()
	release := func() {
		p.mu.Lock()
		selected.users--
		if selected.users == 0 {
			selected.idle = time.Now()
			p.used = selected.idle
			p.scheduleCleanup()
		}
		p.notifyLocked()
		p.mu.Unlock()
	}
	conn, err := selected.engine.Open(ctx, target)
	if err != nil {
		release()
		return nil, err
	}
	return &pooledNativeConn{Conn: conn, release: release}, nil
}

type pooledNativeConn struct {
	*native.Conn
	once    sync.Once
	release func()
	err     error
}

func (c *pooledNativeConn) Close() error {
	c.once.Do(func() { c.err = c.Conn.Close(); c.release() })
	return c.err
}
