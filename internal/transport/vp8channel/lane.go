package vp8channel

// ai-generated: the whole file (issue #12: a data lane that goes quiet while
// the peer acknowledges nothing, so an SFU that stopped forwarding the stream
// can take it back, and then stays under what the SFU let through).

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"

	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

const (
	// defaultBlackoutAfter is how long a push may go out with no
	// acknowledgement arriving at all before the lane counts its direction
	// as dark. An SFU that finds a stream over its budget for the receiver
	// stops forwarding all of it, control included, and forwards it again
	// only once the stream is back under the budget. KCP never gets it
	// there: each retransmission timeout resends every unacknowledged
	// segment, so the stream stays loud, and dark, for minutes (issue #12).
	// Acknowledgements come back within a round trip, a few hundred
	// milliseconds on these relays; on a lossy one a burst of loss can
	// hold them back for two seconds or so, and three seconds of none while
	// pushes go out is a dark path. JVB, which re-allocates every 5 s, takes
	// a stream back at the next allocation after it went quiet.
	defaultBlackoutAfter = 3 * time.Second
	// defaultProbeEvery is how often a dark lane's conn lets one of the
	// pushes KCP resends through: a trickle any budget forwards, and the
	// push brings back the acknowledgement that ends the dark spell once
	// the path is back.
	defaultProbeEvery = 250 * time.Millisecond
	// capQueue is how long KCP's send window takes to go out at a capped
	// lane's pace, so a capped lane does not queue seconds of data for
	// timeouts to resend on top of. It is what a capped lane waits before
	// its own queue, and KCP reads that wait as the round trip: a second of
	// it put every retransmission a second and a half out and cost a third
	// of the throughput on a path losing one packet in thirty (4.6 Mbit/s
	// at 300 ms against 3.7 at a second, with 4.5 uncapped). Below a
	// round trip the window stops covering the pipe instead, which is what
	// the floor of minCapWindow segments is for.
	capQueue = 300 * time.Millisecond
	// minCapWindow is the fewest segments a capped lane lets KCP keep in
	// flight.
	minCapWindow = 32
	// ai-generated: adaptEvery, adaptFloor and their comment.
	// An uncapped lane's KCP send window is twice what the path carried in
	// its shortest round trip, resized every adaptEvery and never below
	// adaptFloor. Without congestion control KCP fills whatever window it
	// has, and everything in it queues ahead of the next stream's first
	// bytes: 4096 segments at ~1.3 MB/s kept a small request behind a long
	// download for 2.7 s on a 250 ms path, 512 for 0.7 s at the same rate.
	adaptEvery = time.Second
	adaptFloor = 512
	// ai-generated: queueBudget and its comment.
	// The floor is for the climb: a lane that writes little has a small
	// window by twice its rate, and a burst would wait on it. Once the
	// session's round trip runs more than queueBudget over the shortest it
	// has seen, the path is holding a queue, and the floor only deepens it:
	// on a phone's uplink at a few Mbit/s 512 segments are seconds, the
	// answers to the peer's pushes wait behind them, and the peer counts
	// its path dark. What the lane writes is no measure then either: a
	// socket in front of a full modem takes far more than gets through. So
	// until the lane goes quiet again its window is twice what the peer
	// acknowledged over the shortest round trip, which settles a round trip
	// of queue and grows as the path frees up.
	queueBudget = 250 * time.Millisecond
	// ai-generated: queuePaceGain and its comment.
	// A window bounds what KCP sends new, not what it sends again: with no
	// congestion control (nc=1) every loss on a full uplink comes back as a
	// resend at once, the resends overflow the buffer they were lost in, and
	// a stream's next bytes wait at the peer behind the hole. While the path
	// queues the lane therefore also writes no faster than queuePaceGain
	// times the most delivered in a second of the last four: over what got
	// through by enough to find more, never the whole overdrive. The best of
	// four, not the last: a second that got nothing through would otherwise
	// pace the lane down to nothing, and nothing would get through after it.
	queuePaceGain = 1.25
	// ai-generated: repeatMax, repeatAfter and their comment.
	// A light sample that carries pushes, one with nothing queued behind it,
	// is written again once repeatAfter has passed. Behind a lost packet with
	// nothing after it KCP waits for a resend timeout, at least two round
	// trips here, and pion's NACK for a whole interval plus one; the repeat
	// is there a frame later. What it costs is the light traffic twice, and
	// none of the bulk: a sample over repeatMax, about two RTP packets, goes
	// once.
	repeatMax   = 2 * kcpMTU
	repeatAfter = 10 * time.Millisecond

	// The KCP segment header as kcp-go lays it out: conv, cmd, frg, wnd,
	// ts, sn, una, len, little-endian.
	kcpCmdOff = 4
	kcpLenOff = 20
)

// monoBase anchors monoNow. The lane compares instants taken on two
// goroutines, so they come off the monotonic clock: a wall clock stepped by
// the system would fake a dark spell or hide one.
var monoBase = time.Now() //nolint:gochecknoglobals // process-wide monotonic anchor, read-only

// monoNow is nanoseconds on the monotonic clock since monoBase, never zero.
func monoNow() int64 { return int64(time.Since(monoBase)) + 1 }

// dataLane carries one reliable data queue to the track: the client's from
// writerLoop, a server peer's from its pump. It watches the pushes it writes
// and the acknowledgements its KCP conn receives. While the peer acknowledges
// nothing it has the conn hold pushes back; once the peer answers again it
// writes at most half of what it was writing, and grows back from there.
type dataLane struct {
	out chan *packetBuffer
	// acks holds what only acknowledges the peer, written ahead of out;
	// nil where the conn queues everything on out.
	acks chan *packetBuffer
	// conn is the KCP conn of the queue, whose inbound acknowledgements
	// answer the pushes; nil while there is none.
	conn func() *kcpConn
	// window sets the send window of the queue's KCP session, in segments.
	window func(segments int)
	// kick says out went from empty to not; the writer then flushes at once
	// rather than at its next tick. ai-generated: the idle kick.
	kick <-chan struct{}
	// path is what the peer's two lanes know of their one path, side this
	// lane's place in it; nil for a lane alone. ai-generated (second lane).
	path *pathShare
	side int
	// srtt reads the session's smoothed round trip in milliseconds; nil
	// leaves the window to the caps. ai-generated: srtt and the adapt state.
	srtt      func() int32
	minRTT    int32
	adapted   int
	adaptedAt int64
	// queuing holds from a round trip over queueBudget until the lane goes
	// quiet, acked is the conn's count at the last adapt, deliveries the
	// rates delivered over the last four adapts and qpace the cap queuing
	// puts on the lane. ai-generated: the queue check, the delivered rate
	// and the queue pace.
	queuing    bool
	acked      uint64
	deliveries [4]float64
	qpace      pace
	// name tells the lane apart in the log.
	name string

	pending  *packetBuffer
	batchBuf []byte
	// ackPending and ackBuf are pending and batchBuf for acks.
	ackPending *packetBuffer
	ackBuf     []byte

	// seen is the conn the state below refers to: a restarted plane is a
	// new session, not an unanswered or capped old one.
	seen *kcpConn
	// pushSince is when the oldest push with no acknowledgement arriving
	// after it went out, zero when there is none.
	pushSince int64
	darkSince int64
	// darkRate is the busiest second the lane wrote before its current dark
	// spell, the rate the spell's cap is cut from.
	darkRate float64

	// repeat is the light sample written again at repeatAt; empty when none
	// waits. ai-generated: the tail repeat.
	repeat   []byte
	repeatAt int64

	// pace is the cap the lane keeps once it has been dark, frames the one
	// it keeps on a path that loses packets.
	pace   pace
	frames frameCap
	// heldBack says the last flush had a frame to write and did not, because
	// the publisher's bucket or the lane's own cap held it: the writer loop
	// reads it so that a held tick does not count as an idle one and turn
	// into a keepalive (olcrtc#26).
	heldBack bool
}

// flush writes this tick's data through write and reports whether a sample
// went out. While the lane is dark its conn drops the pushes KCP resends, so
// what is queued is what answers the peer, and a probe now and then.
func (l *dataLane) flush(p *streamTransport, write func([]byte) bool) bool {
	now := monoNow()
	switch {
	case l.watch(p, now):
		l.seen.probe() // on the lane's cadence, see kcpConn.probe
	case l.pace.grow(now, cmp.Or(p.growEvery, defaultGrowEvery), p.fullRate()):
		l.resize(p)
		if l.pace.rate == 0 {
			l.frames.handBackToFrames()
		}
	}
	l.adapt(p, now)
	if l.seen != nil {
		l.seen.flushParked(now) // ai-generated: post-send resend veto.
	}
	acked := l.sendAcks(p, write)
	repeated := l.sendRepeat(p, now, write)
	sent := l.send(p, now, write)
	if l.seen != nil {
		share, verdict := l.frames.judge(&l.seen.delivery, p.fullPackets())
		switch verdict {
		case verdictNone:
		case verdictFrames:
			l.resize(p)
			logger.Infof("vp8channel: %s: %d%% of pushed packets answered, %s", l.name, int(share*100), l.frameNote())
		case verdictRate:
			l.pace.cutTo(share * l.pace.sentRate(now))
			l.resize(p)
			logger.Infof("vp8channel: %s: %d%% answered, smaller frames lift none - pacing at delivered: at most %d KiB/s",
				l.name, int(share*100), int(l.pace.rate)>>10)
		case verdictRateCut:
			l.pace.cutTo(share * l.pace.sentRate(now))
			l.resize(p)
			logger.Infof("vp8channel: %s: %d%% answered over the pace - cut to what is delivered: at most %d KiB/s",
				l.name, int(share*100), int(l.pace.rate)>>10)
		}
	}
	return sent || acked || repeated
}

// sendRepeat writes the waiting repeat once it is due, unless the bucket is
// short: it is a spare copy, never worth holding real data back for.
//
// ai-generated: the whole function (the tail repeat).
func (l *dataLane) sendRepeat(p *streamTransport, now int64, write func([]byte) bool) bool {
	if len(l.repeat) == 0 || now-l.repeatAt < int64(repeatAfter) {
		return false
	}
	sample := l.repeat
	l.repeat = l.repeat[:0]
	return p.readyToSend(sample) && write(sample)
}

// keepRepeat copies a sample just written for sendRepeat when it is light,
// carried pushes and the lane is neither capped nor dark.
//
// ai-generated: the whole function (the tail repeat).
func (l *dataLane) keepRepeat(sample []byte, pushed bool, now int64) {
	if !pushed || len(sample) > repeatMax || l.pending != nil || len(l.out) > 0 ||
		l.darkSince != 0 || l.pace.rate > 0 || l.frames.limit > 0 {
		return
	}
	l.repeat = append(l.repeat[:0], sample...)
	l.repeatAt = now
}

// frameNote says what the frame cap is now, for the log.
func (l *dataLane) frameNote() string {
	if l.frames.limit == 0 {
		return "full frames again"
	}
	return fmt.Sprintf("at most %d packets a frame from now", l.frames.limit)
}

// sendAcks writes the queued packets that only acknowledge the peer, in one
// sample, and reports whether it wrote one. They go uncapped: they are small,
// and the peer's lane counts its path dark without them. The publisher's
// bucket is charged for them where the sample is written, as it is for
// control frames and keepalives, but it never holds them back (olcrtc#26).
func (l *dataLane) sendAcks(p *streamTransport, write func([]byte) bool) bool {
	first := l.ackPending
	l.ackPending = nil
	if first == nil {
		select {
		case first = <-l.acks:
		default:
			return false
		}
	}
	if !p.canBatch(first.data) {
		_ = write(first.data)
		first.release()
		return true
	}
	sample, pending := p.batchSampleFrom(l.acks, first, l.ackBuf[:0])
	l.ackPending = pending
	_ = write(sample)
	l.ackBuf = sample[:0]
	return true
}

// watch reports whether pushes have gone unanswered for the blackout window.
// Going dark, it has the conn drop pushes and clears the ones already queued;
// coming back, it lets pushes through again, and after a long spell halves
// the lane's pace. Both are logged.
func (l *dataLane) watch(p *streamTransport, now int64) bool {
	conn := l.conn()
	if conn != l.seen {
		if l.seen != nil {
			l.seen.hold(0)
		}
		l.seen, l.pushSince, l.darkSince, l.pace, l.frames = conn, 0, 0, pace{}, frameCap{}
		l.minRTT, l.adapted, l.adaptedAt, l.acked, l.queuing = 0, 0, 0, 0, false
		l.deliveries, l.qpace = [len(l.deliveries)]float64{}, pace{}
	}
	if conn == nil {
		return false
	}
	if l.pushSince != 0 && conn.lastAck.Load() >= l.pushSince {
		l.pushSince = 0
	}
	dark := l.pushSince != 0 && now-l.pushSince >= int64(cmp.Or(p.blackoutAfter, defaultBlackoutAfter))
	switch {
	case dark && l.darkSince == 0:
		l.darkSince, l.darkRate = now, l.pace.sentRate(now)
		conn.hold(cmp.Or(p.probeEvery, defaultProbeEvery))
		l.sift()
		frames := ""
		// ai-generated: the busy check. A lane that wrote little before the
		// spell did not lose its frames to the path: what went unanswered is
		// the way back, a peer busy sending its own bulk. Halving its cap
		// then only throttles the bulk it sends next.
		if l.darkRate >= quietRate && l.frames.halve(p.fullPackets()) {
			l.resize(p)
			frames = ", " + l.frameNote()
		}
		logger.Infof("vp8channel: %s: nothing acknowledged for %s, holding pushes back until the peer answers%s",
			l.name, time.Duration(now-l.pushSince).Round(time.Millisecond), frames)
	case !dark && l.darkSince != 0:
		conn.hold(0)
		l.settle(p, now)
		l.darkSince = 0
		l.frames.forget()
	}
	return dark
}

// settle ends a dark spell. A spell held for half the blackout window or
// longer was an SFU that stopped forwarding the stream, which takes seconds
// to take it back, and the lane goes on at half of what it was writing; a
// shorter one was a burst of loss, and the lane goes on as it was.
func (l *dataLane) settle(p *streamTransport, now int64) {
	held := time.Duration(now - l.darkSince)
	after := ""
	if held >= cmp.Or(p.blackoutAfter, defaultBlackoutAfter)/2 && l.pace.slow(now, l.darkRate, p.fullRate()) {
		l.resize(p)
		after = fmt.Sprintf(", at most %d KiB/s from now", int(l.pace.rate)>>10)
	}
	logger.Infof("vp8channel: %s: the peer answers again after %s dark%s", l.name, held.Round(time.Millisecond), after)
}

// resize sets the KCP send window to what the lane writes in capQueue at the
// lower of its caps, or back to the transport's own window without one. That
// window, which the publish limiter cuts for a paced writer (olcrtc#26), is
// the ceiling: a lane only ever asks for less than the transport runs with.
func (l *dataLane) resize(p *streamTransport) {
	if l.window == nil {
		return
	}
	l.adapted = 0 // ai-generated: adapt resizes again once the caps lift.
	segments := p.sendWindow
	rate := l.pace.rate
	if l.frames.limit > 0 {
		frameRate := float64(l.frames.limit*kcpMTU) * float64(time.Second) / float64(p.frameInterval)
		if rate == 0 || frameRate < rate {
			rate = frameRate
		}
	}
	if rate > 0 {
		segments = min(max(int(rate*capQueue.Seconds())/kcpMTU, minCapWindow), segments)
	}
	l.window(segments)
}

// adapt sizes an uncapped lane's send window to twice what it wrote over the
// shortest round trip its session has seen, between adaptFloor and the
// transport's window; a capped or dark lane keeps what resize gave it.
//
// ai-generated: the whole function.
func (l *dataLane) adapt(p *streamTransport, now int64) {
	if l.srtt == nil || l.window == nil || l.seen == nil || now-l.adaptedAt < int64(adaptEvery) {
		return
	}
	delivered := l.noteDelivered(time.Duration(now - l.adaptedAt))
	l.adaptedAt = now
	rtt := l.srtt()
	if sent := l.seen.sentRTT(); sent > 0 { // ai-generated: the queue pace.
		rtt = sent
	}
	if rtt > 0 && (l.minRTT == 0 || rtt < l.minRTT) {
		l.minRTT = rtt
	}
	if l.minRTT == 0 || l.darkSince != 0 || l.pace.rate > 0 || l.frames.limit > 0 {
		return
	}
	sent, queuing := l.pace.sentRate(now), l.queuing
	rate, floor := l.windowRate(sent, delivered, rtt)
	rate = l.share(rate, sent, queuing, now)
	l.queuePace()
	bdp := rate * float64(l.minRTT) / 1000
	segments := min(max(int(2*bdp)/kcpMTU, floor), p.sendWindow)
	if segments != l.adapted {
		l.adapted = segments
		l.window(segments)
	}
}

// noteDelivered returns the rate the peer acknowledged since the last adapt,
// since ago, and keeps it among the last four.
//
// ai-generated: the whole function (the delivered rate).
func (l *dataLane) noteDelivered(since time.Duration) float64 {
	acked := l.seen.acked.Load()
	delivered := float64((acked-l.acked)*kcpMTU) / since.Seconds()
	l.acked = acked
	copy(l.deliveries[1:], l.deliveries[:len(l.deliveries)-1])
	l.deliveries[0] = delivered
	return delivered
}

// queuePace sets the queue cap for the lane's state: a pace of
// queuePaceGain over the best second delivered while the path queues, none
// otherwise.
//
// ai-generated: the whole function (the queue pace).
func (l *dataLane) queuePace() {
	if !l.queuing {
		l.qpace.rate = 0
		return
	}
	l.qpace.rate = max(queuePaceGain*l.bestDelivered(), minPaceRate)
}

// sampleLimit is how many packets the next sample may carry under the frame
// cap and the lane's paces, false when the paces allow none now; the lane
// then notes that it held data back.
func (l *dataLane) sampleLimit(p *streamTransport, now int64) (int, bool) {
	limit := cmp.Or(l.frames.limit, p.fullPackets())
	allow := l.allow(now)
	if allow < 0 {
		return limit, true
	}
	if allow == 0 {
		queued := l.pending != nil || len(l.out) > 0
		l.heldBack = queued
		l.pace.held = l.pace.held || (queued && l.pace.rate > 0)
		return 0, false
	}
	return min(max(allow/kcpMTU, 1), limit), true
}

// allow is what the lane may write now under its caps, the dark spell's and
// the queue's, or -1 under neither. ai-generated: the queue pace.
func (l *dataLane) allow(now int64) int {
	allow := l.pace.allow(now)
	if q := l.qpace.allow(now); q >= 0 && (allow < 0 || q < allow) {
		allow = q
	}
	return allow
}

// windowRate is the rate adapt sizes the window by and the floor under it:
// what the lane writes over adaptFloor, or, from a round trip over
// queueBudget until the lane goes quiet, the lower of that and what was
// delivered over minCapWindow.
//
// ai-generated: the whole function (the queue check and the delivered rate).
func (l *dataLane) windowRate(sent, delivered float64, rtt int32) (float64, int) {
	switch {
	case time.Duration(rtt-l.minRTT)*time.Millisecond > queueBudget:
		l.queuing = true
	case sent < quietRate:
		l.queuing = false
	}
	if l.queuing {
		// ai-generated: the best of the last four seconds, as the queue pace
		// takes, not the last one alone: on a phone's path one second's
		// acknowledgements come in bunches, a light second shrank the window
		// below the pipe, and the next second carried less for it.
		return min(sent, max(delivered, l.bestDelivered())), minCapWindow
	}
	return sent, adaptFloor
}

// share notes the lane's state on the peer's path and, for a lane that has
// just found the path queuing, starts its rate at what the other lane got
// through (seed). ai-generated.
func (l *dataLane) share(rate, sent float64, queuing bool, now int64) float64 {
	if l.queuing && !queuing {
		rate = max(rate, l.seed(now))
	}
	l.path.note(l.side, sent >= quietRate, l.bestDelivered(), now)
	return rate
}

// seed starts a lane that has just found the path queuing at what the other
// lane of the peer last got through, when that one has gone quiet: the next
// connection of a download that hops between lanes took a whole climb from
// the rate of its first second, and every new connection a speed test opens
// does. ai-generated.
func (l *dataLane) seed(now int64) float64 {
	best := l.path.recent(l.side, now)
	if best > l.bestDelivered() {
		l.deliveries[0] = best
	}
	return best
}

// pathShareFor is how long what a lane got through stays a fair start for
// the other lane of its peer. ai-generated.
const pathShareFor = 4 * time.Second

// pathShare is what the two lanes of a peer know of the path they share: the
// best second the last busy one got through, and which one is busy now.
// ai-generated (second lane).
type pathShare struct {
	mu   sync.Mutex
	best float64
	at   int64
	busy [2]bool
}

// note records side's state at one of its adapts.
func (s *pathShare) note(side int, busy bool, best float64, now int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.busy[side] = busy
	if busy && best > 0 {
		s.best, s.at = best, now
	}
}

// recent is what the other side got through lately, when it is quiet now;
// zero otherwise, so two busy lanes never start on one path's whole rate.
func (s *pathShare) recent(side int, now int64) float64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.busy[1-side] || now-s.at > int64(pathShareFor) {
		return 0
	}
	return s.best
}

// bestDelivered is the most the peer acknowledged in a second of the last
// four. ai-generated.
func (l *dataLane) bestDelivered() float64 {
	best := 0.0
	for _, rate := range l.deliveries {
		best = max(best, rate)
	}
	return best
}

// fullRate is the most a data lane writes per second uncapped: a full sample
// every frame.
func (p *streamTransport) fullRate() float64 {
	sample := min(p.batchSize*(epochHdrLen+kcpMTU+wireCRCLen), defaultMaxPayloadSize)
	return float64(sample) * float64(time.Second) / float64(p.frameInterval)
}

// fullPackets is how many KCP packets an uncapped sample carries: the batch
// size, or what fits in a sample's payload, whichever is smaller. The frame
// cap is a share of this, so the batch size alone would put it out by the
// ratio between the two: with the app's numbers a sample holds 43 packets,
// not 64. A sample's size is defaultMaxPayloadSize, the one publishBurstBytes
// (olcrtc#26) measures the publisher's bucket in; this reads the same number
// in packets.
func (p *streamTransport) fullPackets() int {
	room := (defaultMaxPayloadSize - epochHdrLen - len(kcpBatchMagic)) / (batchLenLen + kcpMTU + wireCRCLen)
	return max(min(p.batchSize, room), 1)
}

// send writes the next queued packet, batched with those behind it as far as
// the transport batches and the cap allows, notes when it carried the first
// unanswered push, and reports whether a sample went out.
func (l *dataLane) send(p *streamTransport, now int64, write func([]byte) bool) bool {
	limit, ok := l.sampleLimit(p, now)
	if !ok {
		return false
	}
	frame := l.takeFresh(now)
	if frame == nil {
		l.heldBack = false
		return false
	}
	// ai-generated: the rate check (olcrtc#26). What a lane pushes counts
	// against the publisher's ceiling, so it waits in the lane's own pending
	// slot for the bucket, where the cap and the dark spells can still see
	// it. Only one of the two holds a frame at a time, and nothing is
	// charged here: every sample is charged once, where it is written.
	if !p.readyToSend(frame.data) {
		l.pending, l.heldBack = frame, true
		l.pace.held = l.pace.held || l.pace.rate > 0
		return false
	}
	var sample []byte
	if p.canBatch(frame.data) {
		sample, l.pending = p.batchSampleUpTo(l.out, frame, l.batchBuf[:0], limit)
		l.batchBuf = sample[:0]
	} else {
		sample = frame.data
		defer frame.releaseSent()
	}
	if write(sample) {
		pushed := l.notePushes(sample)
		if pushed && l.pushSince == 0 {
			l.pushSince = now
		}
		l.keepRepeat(sample, pushed, now)
	}
	l.heldBack = false
	l.pace.wrote(now, len(sample))
	l.qpace.wrote(now, len(sample))
	l.pace.held = l.pace.held || (l.pace.rate > 0 && (l.pending != nil || len(l.out) > 0))
	return true
}

// sift drops the pushes already queued when the lane goes dark, keeping what
// answers the peer: the peer's own lane may be dark too, and it only comes
// back on the acknowledgements this one sends. KCP resends whatever pushes
// it still needs, and the last push dropped here is the conn's first probe.
func (l *dataLane) sift() {
	var keep []*packetBuffer
	for range cap(l.out) + 1 {
		frame := l.take()
		if frame == nil {
			break
		}
		if len(frame.data) > epochHdrLen+wireCRCLen && answers(frame.data[epochHdrLen:]) {
			keep = append(keep, frame)
			continue
		}
		if l.seen != nil && len(frame.data) > epochHdrLen+wireCRCLen {
			l.seen.keepProbe(frame.data[epochHdrLen : len(frame.data)-wireCRCLen])
		}
		frame.release()
	}
	for _, frame := range keep {
		select {
		case l.out <- frame:
		default:
			frame.release()
		}
	}
}

// takeFresh is take for a capped lane: pushes that have waited for twice
// capQueue are dropped on the way. Coming out of a dark spell KCP resends
// its whole window, far more than the cap carries, and at the cap the queue
// behind that would hold its resends of the head for seconds. KCP resends
// what it still needs; what answers the peer always goes.
func (l *dataLane) takeFresh(now int64) *packetBuffer {
	for range cap(l.out) + 1 {
		frame := l.take()
		if frame == nil || (l.pace.rate == 0 && l.qpace.rate == 0 && l.frames.limit == 0) ||
			now-frame.queued <= 2*int64(capQueue) ||
			(len(frame.data) > epochHdrLen && answers(frame.data[epochHdrLen:])) {
			return frame
		}
		frame.release()
	}
	return nil
}

// take returns the packet carried over from the last batch or the next
// queued one, nil when there is none.
func (l *dataLane) take() *packetBuffer {
	if frame := l.pending; frame != nil {
		l.pending = nil
		return frame
	}
	select {
	case frame := <-l.out:
		return frame
	default:
		return nil
	}
}

// release returns the carried-over packets to their pool.
func (l *dataLane) release() {
	for _, frame := range []**packetBuffer{&l.pending, &l.ackPending} {
		if *frame != nil {
			(*frame).release()
			*frame = nil
		}
	}
}

// notePushes counts the packets of a written data sample, one queued packet
// or a batch of them behind the epoch header, that hold a KCP push, for the
// frame cap, and reports whether any did.
func (l *dataLane) notePushes(sample []byte) bool {
	if len(sample) <= epochHdrLen {
		return false
	}
	found, last := false, uint32(0)
	splitKCPPayload(sample[epochHdrLen:], func(packet []byte) {
		if len(packet) < wireCRCLen {
			return
		}
		st := stampsOf(packet[:len(packet)-wireCRCLen])
		if st.pushed && l.seen != nil {
			l.frames.pushed(&l.seen.delivery, st.push)
		}
		found, last = found || st.pushed, cmp.Or(st.push, last)
	})
	if found && l.seen != nil {
		l.frames.wrote(&l.seen.delivery, last)
	}
	return found
}

// pushes reports whether a KCP packet holds a push segment. kcp-go packs
// acknowledgements first, so a packet of them alone is walked to its end.
func pushes(segs []byte) bool {
	for len(segs) >= kcp.IKCP_OVERHEAD {
		if segs[kcpCmdOff] == kcp.IKCP_CMD_PUSH {
			return true
		}
		size := binary.LittleEndian.Uint32(segs[kcpLenOff:])
		rest := segs[kcp.IKCP_OVERHEAD:]
		if uint64(size) > uint64(len(rest)) {
			return false
		}
		segs = rest[size:]
	}
	return false
}

// answers reports whether a KCP packet answers the other side: it opens with
// an acknowledgement, or with the window size a probe asked for. kcp-go
// writes those ahead of any push, so the first segment tells.
func answers(packet []byte) bool {
	if len(packet) < kcp.IKCP_OVERHEAD {
		return false
	}
	cmd := packet[kcpCmdOff]
	return cmd == kcp.IKCP_CMD_ACK || cmd == kcp.IKCP_CMD_WINS
}
