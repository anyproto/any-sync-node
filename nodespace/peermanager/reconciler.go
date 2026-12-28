package peermanager

import (
	"context"
	"encoding/hex"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/util/periodicsync"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-node/nodehead"
	"github.com/anyproto/any-sync-node/nodespace"
	"github.com/anyproto/any-sync-node/nodestorage"
)

const (
	// compareDelay is the time from a change to the comparison
	compareDelay = time.Minute
	// retryDelay is the time to the next comparison of copies that differ, it doubles up to maxRetryDelay
	retryDelay    = 30 * time.Second
	maxRetryDelay = 2 * time.Hour
	// redialDelay is the time from a failed dial to the next one.
	// It must be longer than the idle time after which the pool forgets a peer it refused, and than dialTimeout.
	redialDelay = 2 * time.Minute
	dialTimeout = time.Minute
	// checkPeriod is how often due marks are looked for
	checkPeriod    = 5 * time.Second
	compareTimeout = 30 * time.Second
	// syncTimeout is long because missing trees are fetched one by one, and either side may have to restore the space first
	syncTimeout  = 5 * time.Minute
	closeTimeout = 10 * time.Second
	// workersPerPeer is low because a peer slows down callers above ten sub connections
	workersPerPeer = 4
	// loadsPerSecond limits how many spaces are open only to be synced: each stays open for some minutes
	loadsPerSecond = 1
)

// reconcilerLog has a name of its own, because log has a line for every message that is sent
var reconcilerLog = logger.NewNamed(CName + ".reconciler")

// reconciler compares changed spaces with their other owners and syncs the copies that differ.
// A broadcast can be dropped by any full queue on its way, mostly without an error for the sender,
// and an idle space is closed before its next head sync.
type reconciler struct {
	nodeConf nodeconf.Service
	pool     pool.Pool
	nodeHead nodehead.NodeHead
	spaces   nodespace.Service
	loads    *rate.Limiter

	mu    sync.Mutex
	peers map[string]*peerMarks

	loop periodicsync.PeriodicSync
	wg   sync.WaitGroup
	stat reconcilerStat
}

// peerMarks holds the spaces to compare with one peer
type peerMarks struct {
	marks map[string]mark
	// running holds the marks that workers are busy with. A change meanwhile makes a new one that waits for it.
	running map[string]mark
	workers int
	// dialAfter holds back workers while the peer is dialled and after that has failed
	dialAfter time.Time
}

// nextDue returns the mark that has been due for the longest time.
// Only one worker loads spaces, because it has to wait for its turn. The others are for the open ones.
// It looks at all marks: these are some thousands even after a day without the peer, and 100,000 take about 2 ms.
func (p *peerMarks) nextDue(now time.Time) (spaceId string, next mark, ok bool) {
	loading := false
	for _, m := range p.running {
		loading = loading || m.load
	}
	for id, m := range p.marks {
		if _, running := p.running[id]; running || m.due.After(now) || m.load && loading {
			continue
		}
		if !ok || m.due.Before(next.due) {
			spaceId, next, ok = id, m, true
		}
	}
	return
}

// isDone tells if there is nothing to remember about the peer
func (p *peerMarks) isDone(now time.Time) bool {
	return len(p.marks) == 0 && p.workers == 0 && !p.dialAfter.After(now)
}

type mark struct {
	due time.Time
	// delay is the time from the last comparison to due
	delay time.Duration
	// heads are what the last comparison found
	heads heads
	// load is set for a space that differs and has to be loaded for a sync
	load bool
}

// later returns the mark for the next comparison
func (m mark) later() mark {
	m.delay = min(max(2*m.delay, retryDelay), maxRetryDelay)
	m.due = time.Now().Add(m.delay)
	m.load = false
	return m
}

// heads are the total hashes of the two copies
type heads struct {
	local, remote string
}

// noCopy is the head of a peer that has no such space. It is no hash, not even that of an empty space.
const noCopy = "none"

func newReconciler(a *app.App) *reconciler {
	r := &reconciler{
		nodeConf: a.MustComponent(nodeconf.CName).(nodeconf.Service),
		pool:     a.MustComponent(pool.CName).(pool.Pool),
		nodeHead: a.MustComponent(nodehead.CName).(nodehead.NodeHead),
		spaces:   a.MustComponent(nodespace.CName).(nodespace.Service),
		loads:    rate.NewLimiter(loadsPerSecond, 1),
		peers:    make(map[string]*peerMarks),
	}
	r.loop = periodicsync.NewPeriodicSyncDuration(checkPeriod, 0, r.check, reconcilerLog)
	if m := a.Component(metric.CName); m != nil {
		registerMetric(r, m.(metric.Metric).Registry())
	}
	a.MustComponent(spacestorage.CName).(nodestorage.NodeStorage).OnSpaceChange(r.spaceChanged)
	return r
}

func (r *reconciler) run() {
	r.loop.Run()
}

func (r *reconciler) close(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, closeTimeout)
	defer cancel()
	// the loop is the only one that adds to wg, and its context ends the workers
	r.loop.Close()
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// spaceChanged marks the space to be compared with its other owners
func (r *reconciler) spaceChanged(spaceId string) {
	peerIds := r.nodeConf.NodeIds(spaceId)
	due := time.Now().Add(compareDelay)
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, peerId := range peerIds {
		p, ok := r.peers[peerId]
		if !ok {
			p = &peerMarks{marks: make(map[string]mark), running: make(map[string]mark)}
			r.peers[peerId] = p
		}
		m := mark{due: due}
		// a space that changes all the time must be compared too, so an earlier time stays
		if old, ok := p.marks[spaceId]; ok && old.due.Before(due) {
			m.due = old.due
		}
		p.marks[spaceId] = m
	}
}

// check adds a worker for every peer that has due marks and not all its workers yet.
// Each peer has its own ones, so a peer that is down or slow doesn't hold up the others.
func (r *reconciler) check(ctx context.Context) error {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	for peerId, p := range r.peers {
		if p.isDone(now) {
			delete(r.peers, peerId)
			continue
		}
		if p.workers == workersPerPeer || p.dialAfter.After(now) {
			continue
		}
		if _, _, ok := p.nextDue(now); !ok {
			continue
		}
		p.workers++
		p.dialAfter = now.Add(redialDelay)
		r.wg.Go(func() { r.work(ctx, peerId, p) })
	}
	return nil
}

// work handles due marks until there are none or the peer is gone
func (r *reconciler) work(ctx context.Context, peerId string, marks *peerMarks) {
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		marks.workers--
	}()
	p, err := r.dial(ctx, peerId)
	if ctx.Err() != nil {
		// the node shuts down, which says nothing about the peer
		return
	}
	var dialAfter time.Time
	if err != nil {
		dialAfter = time.Now().Add(redialDelay)
	}
	r.mu.Lock()
	marks.dialAfter = dialAfter
	r.mu.Unlock()
	if err != nil {
		r.stat.dialErrors.Add(1)
		reconcilerLog.InfoCtx(ctx, "can't compare spaces: no connection to peer", zap.String("peerId", peerId), zap.Error(err))
		r.prune(peerId, marks)
		return
	}
	for ctx.Err() == nil && !p.IsClosed() {
		spaceId, m, ok := r.take(marks)
		if !ok {
			return
		}
		next, again := r.reconcile(ctx, p, spaceId, m)
		r.finish(marks, spaceId, next, again)
	}
}

func (r *reconciler) dial(ctx context.Context, peerId string) (peer.Peer, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	return r.pool.Get(ctx, peerId)
}

// prune removes the marks that are of no use any more: the peer may never come back
func (r *reconciler) prune(peerId string, marks *peerMarks) {
	r.mu.Lock()
	spaceIds := slices.Collect(maps.Keys(marks.marks))
	r.mu.Unlock()
	for _, spaceId := range spaceIds {
		// one by one, because changes wait for the lock
		r.mu.Lock()
		if !r.isShared(spaceId, peerId) {
			delete(marks.marks, spaceId)
		}
		r.mu.Unlock()
	}
}

// take removes the mark before the comparison: a change during it makes a new one
func (r *reconciler) take(marks *peerMarks) (spaceId string, m mark, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if spaceId, m, ok = marks.nextDue(time.Now()); ok {
		delete(marks.marks, spaceId)
		marks.running[spaceId] = m
	}
	return
}

func (r *reconciler) finish(marks *peerMarks, spaceId string, next mark, again bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(marks.running, spaceId)
	if _, changed := marks.marks[spaceId]; again && !changed {
		marks.marks[spaceId] = next
	}
}

// waiting returns the number of marks
func (r *reconciler) waiting() (n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.peers {
		n += len(p.marks)
	}
	return
}

// isShared tells if this node has the space and both nodes are its owners
func (r *reconciler) isShared(spaceId, peerId string) bool {
	if !r.nodeConf.IsResponsible(spaceId) || !slices.Contains(r.nodeConf.NodeIds(spaceId), peerId) {
		return false
	}
	_, err := r.nodeHead.GetHead(spaceId)
	return err == nil
}

// reconcile compares the copies of the space and syncs them if they differ.
// It returns the mark for the next comparison and false if there is nothing left to do.
func (r *reconciler) reconcile(ctx context.Context, p peer.Peer, spaceId string, m mark) (next mark, again bool) {
	if !r.isShared(spaceId, p.Id()) {
		return m, false
	}
	log := reconcilerLog.With(zap.String("spaceId", spaceId), zap.String("peerId", p.Id()))
	found, err := r.compare(ctx, p, spaceId)
	if err != nil {
		r.stat.errors.Add(1)
		log.InfoCtx(ctx, "can't compare space", zap.Error(err))
		return m.later(), true
	}
	if found.local == found.remote {
		r.stat.equal.Add(1)
		return m, false
	}
	r.stat.different.Add(1)
	if found != m.heads {
		// the last sync had an effect, so the next one is worth trying soon
		m.heads, m.delay = found, 0
	}
	open := r.isOpen(ctx, spaceId)
	if !open {
		if !m.load {
			m.load = true
			return m, true
		}
		if err = r.loads.Wait(ctx); err != nil {
			return m, true
		}
	}
	log.InfoCtx(ctx, "copies of the space differ, sync", zap.Bool("open", open), zap.Duration("backoff", m.delay))
	if err = r.sync(ctx, p, spaceId); err != nil {
		r.stat.errors.Add(1)
		log.InfoCtx(ctx, "can't sync space", zap.Error(err))
	}
	// a sync goes on in the background, only the next comparison tells its result
	return m.later(), true
}

// isOpen is false for a space that is still loading: to wait for that is up to the worker for loads
func (r *reconciler) isOpen(ctx context.Context, spaceId string) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err := r.spaces.PickSpace(ctx, spaceId)
	return err == nil
}

func (r *reconciler) compare(ctx context.Context, p peer.Peer, spaceId string) (found heads, err error) {
	ctx, cancel := context.WithTimeout(ctx, compareTimeout)
	defer cancel()
	if found.local, err = r.nodeHead.GetHead(spaceId); err != nil {
		return
	}
	found.remote, err = headOf(ctx, p, spaceId)
	return
}

func (r *reconciler) sync(ctx context.Context, p peer.Peer, spaceId string) error {
	ctx, cancel := context.WithTimeout(ctx, syncTimeout)
	defer cancel()
	// it may have waited for its turn, and a load would restore a space that was handed over
	if !r.isShared(spaceId, p.Id()) {
		return nil
	}
	sp, err := r.spaces.GetSpace(ctx, spaceId)
	if err != nil {
		return err
	}
	// the load may have taken long
	if !r.isShared(spaceId, p.Id()) {
		return nil
	}
	r.stat.syncs.Add(1)
	return sp.SyncHeads(ctxWithOnlyPeer(ctx, p))
}

// headOf returns the hash of the peer's copy as its nodehead has it, or noCopy
func headOf(ctx context.Context, p peer.Peer, spaceId string) (head string, err error) {
	var resp *spacesyncproto.HeadSyncResponse
	err = p.DoDrpc(ctx, func(conn drpc.Conn) (e error) {
		resp, e = spacesyncproto.NewDRPCSpaceSyncClient(conn).HeadSync(ctx, &spacesyncproto.HeadSyncRequest{
			SpaceId:  spaceId,
			DiffType: spacesyncproto.DiffType_V3,
			Ranges:   []*spacesyncproto.HeadSyncRange{{From: 0, To: math.MaxUint64}},
		})
		return e
	})
	if err = rpcerr.Unwrap(err); err != nil {
		if errors.Is(err, spacesyncproto.ErrSpaceMissing) {
			return noCopy, nil
		}
		return "", err
	}
	if len(resp.Results) != 1 {
		return "", spacesyncproto.ErrUnexpected
	}
	return hex.EncodeToString(resp.Results[0].Hash), nil
}

type onlyPeerKey struct{}

// ctxWithOnlyPeer makes the peer the only responsible one in GetResponsiblePeers
func ctxWithOnlyPeer(ctx context.Context, p peer.Peer) context.Context {
	return context.WithValue(ctx, onlyPeerKey{}, p)
}
