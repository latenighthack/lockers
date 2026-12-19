package session

import (
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/latenighthack/lockers/go/internal/store"
)

// Live queue bounds. Delivery never blocks on a slow stream: once a stream's
// queue is full it is dropped and the stream recovers from the durable inbox
// (Kotlin's bounded live buffer plus sequence-gap catch-up).
const (
	liveQueueEntries = 256
	liveQueueBytes   = 16 << 20
)

// Hub is this node's registry of open WatchSession streams. The gateway
// accept path calls Deliver/CatchUp after its inbox transaction commits;
// DestroySession calls Close after its transaction commits. At most one stream
// per session is registered: a newer open closes the older stream (Kotlin
// openStreamCancellationChannels).
type Hub struct {
	mu      sync.Mutex
	streams map[string]*live
	closed  bool
	// attach serialises stream attachment with destruction (Kotlin's shared
	// session-authority transaction): a stream is either rejected at attach or
	// registered before a destruction's Close runs.
	attach sync.Mutex
}

// NewHub returns an empty hub.
func NewHub() *Hub { return &Hub{streams: map[string]*live{}} }

type live struct {
	session store.SessionID

	mu      sync.Mutex
	queue   []store.InboxEntry
	bytes   int
	overrun bool // queue dropped: replay the inbox
	catchUp bool // a duplicate delivery may name a pending, undelivered row

	signal chan struct{} // capacity 1: work available
	done   chan struct{} // closed when the stream must end
	once   sync.Once
}

func (l *live) close() { l.once.Do(func() { close(l.done) }) }

func (l *live) notify() {
	select {
	case l.signal <- struct{}{}:
	default:
	}
}

// take drains the pending live work.
func (l *live) take() (entries []store.InboxEntry, replay bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	entries, l.queue, l.bytes = l.queue, nil, 0
	replay = l.overrun || l.catchUp
	l.overrun, l.catchUp = false, false
	return entries, replay
}

// register installs a stream for session, closing any previous one.
func (h *Hub) register(session store.SessionID) *live {
	l := &live{session: append(store.SessionID{}, session...), signal: make(chan struct{}, 1), done: make(chan struct{})}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		l.close()
		return l
	}
	if old := h.streams[string(session)]; old != nil {
		old.close()
	}
	h.streams[string(session)] = l
	return l
}

// unregister removes l if it is still the registered stream. It reports
// whether it was.
func (h *Hub) unregister(l *live) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.streams[string(l.session)] == l {
		delete(h.streams, string(l.session))
		return true
	}
	return false
}

func (h *Hub) get(session store.SessionID) *live {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.streams[string(session)]
}

// Live reports whether session has an open stream on this node.
func (h *Hub) Live(session store.SessionID) bool { return h.get(session) != nil }

// Deliver hands newly accepted (committed) inbox rows to the session's live
// stream, if any. It never blocks.
func (h *Hub) Deliver(session store.SessionID, entries ...store.InboxEntry) {
	l := h.get(session)
	if l == nil || len(entries) == 0 {
		return
	}
	l.mu.Lock()
	if !l.overrun {
		for _, e := range entries {
			size := len(e.Payload)
			if len(l.queue) >= liveQueueEntries || l.bytes+size > liveQueueBytes {
				l.queue, l.bytes, l.overrun = nil, 0, true
				break
			}
			l.queue = append(l.queue, e)
			l.bytes += size
		}
	}
	l.mu.Unlock()
	l.notify()
}

// CatchUp asks the session's live stream to re-read its inbox for pending
// rows it has not delivered (a retried delivery that was first accepted while
// the stream was routed elsewhere).
func (h *Hub) CatchUp(session store.SessionID) {
	l := h.get(session)
	if l == nil {
		return
	}
	l.mu.Lock()
	l.catchUp = true
	l.mu.Unlock()
	l.notify()
}

// Close ends the session's stream on this node (local destruction, or a
// destruction wake from another node).
func (h *Hub) Close(session store.SessionID) {
	h.attach.Lock()
	defer h.attach.Unlock()
	if l := h.get(session); l != nil {
		l.close()
	}
}

// CloseAll ends every stream and refuses new ones (host shutdown).
func (h *Hub) CloseAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, l := range h.streams {
		l.close()
	}
}

// Count returns the number of open streams (a gauge; no session labels).
func (h *Hub) Count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.streams)
}

func unmarshal(b []byte, m proto.Message) error { return proto.Unmarshal(b, m) }
