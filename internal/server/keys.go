package server

// ai-generated: the whole file (panel: a key ring that changes while servers
// run on it, unified with muxconn.RingSource from upstream).

import (
	"context"
	"fmt"
	"sync"

	"github.com/openlibrecommunity/olcrtc/internal/crypto"
	"github.com/openlibrecommunity/olcrtc/internal/muxconn"
)

// Keys is the key ring servers pair peers under. The panel changes it while
// they run: a key added pairs its client from the next first record on, and
// a key removed cuts its peers off in every server on the ring.
type Keys struct {
	ring *muxconn.RingSource
	mu   sync.Mutex
	// cut closes when a key leaves the ring, and is replaced.
	cut chan struct{}
}

// NewKeys builds a ring of keysHex, 64 hex chars each; none is a ring no
// record opens under.
func NewKeys(keysHex []string) (*Keys, error) {
	k := &Keys{ring: muxconn.NewRingSource(crypto.EmptyKeyRing()), cut: make(chan struct{})}
	if err := k.Set(keysHex); err != nil {
		return nil, err
	}
	return k, nil
}

// Set replaces the ring with keysHex. Kept keys preserve their KeySet via
// Reload; the peers of any dropped key are cut off.
func (k *Keys) Set(keysHex []string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	old := k.ring.Ring()
	ring := crypto.EmptyKeyRing()
	if len(keysHex) > 0 {
		var err error
		if ring, err = old.Reload(keysHex, crypto.Server); err != nil {
			return fmt.Errorf("key ring: %w", err)
		}
	}
	k.ring.Swap(ring)
	if old != nil && dropsAny(old, ring) {
		close(k.cut)
		k.cut = make(chan struct{})
	}
	return nil
}

// Ring is the ring as it is now.
func (k *Keys) Ring() *crypto.KeyRing { return k.ring.Ring() }

// RingSource exposes the live RingSource shared with muxconn pin groups.
func (k *Keys) RingSource() *muxconn.RingSource { return k.ring }

// cutoff closes the next time a key leaves the ring.
func (k *Keys) cutoff() <-chan struct{} {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.cut
}

// dropsAny reports whether next lacks a key of prev.
func dropsAny(prev, next *crypto.KeyRing) bool {
	for _, entry := range prev.Entries() {
		if !next.Has(entry.KeyID) {
			return true
		}
	}
	return false
}

// watchKeys cuts off the peers of every key that leaves the ring, until ctx
// ends. The channel is taken before the ring is read, so a key that leaves
// between the two is caught on the next turn.
func (s *Server) watchKeys(ctx context.Context) {
	for {
		cut := s.keys.cutoff()
		s.closeRemoved(ctx, s.keys.Ring())
		select {
		case <-ctx.Done():
			return
		case <-s.done:
			return
		case <-cut:
		}
	}
}
