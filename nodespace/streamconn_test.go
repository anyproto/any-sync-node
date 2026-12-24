package nodespace

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"storj.io/drpc"
	"storj.io/drpc/drpcctx"
)

const streamTestTimeout = 5 * time.Second

type objectStream = spacesyncproto.DRPCSpaceSync_ObjectSyncStreamStream

// remoteNode is the node that the streams are opened to
type remoteNode struct {
	spacesyncproto.DRPCSpaceSyncUnimplementedServer
	*rpctest.TestServer
	onStream func(stream objectStream) error
	// serving is the number of sub connections it serves
	serving atomic.Int32
}

func (n *remoteNode) ServeConn(ctx context.Context, conn net.Conn) error {
	n.serving.Add(1)
	defer n.serving.Add(-1)
	return n.TestServer.ServeConn(ctx, conn)
}

func (n *remoteNode) ObjectSyncStream(stream objectStream) error {
	return n.onStream(stream)
}

func (n *remoteNode) HeadSync(context.Context, *spacesyncproto.HeadSyncRequest) (*spacesyncproto.HeadSyncResponse, error) {
	return &spacesyncproto.HeadSyncResponse{}, nil
}

// remotePeer is the connection to remoteNode
type remotePeer struct {
	peer.Peer
	// releasedOpen counts sub connections that were released before they were closed
	releasedOpen atomic.Int32
}

func (p *remotePeer) ReleaseDrpcConn(ctx context.Context, conn drpc.Conn) {
	select {
	case <-conn.Closed():
	default:
		p.releasedOpen.Add(1)
	}
	p.Peer.ReleaseDrpcConn(ctx, conn)
}

// taken is the number of sub connections that are in use on this side
func (p *remotePeer) taken() int {
	return p.Peer.(peer.StatProvider).ProvideStat().SubConnections
}

func (p *remotePeer) headSync(ctx context.Context) error {
	return p.DoDrpc(ctx, func(conn drpc.Conn) error {
		_, err := spacesyncproto.NewDRPCSpaceSyncClient(conn).HeadSync(ctx, &spacesyncproto.HeadSyncRequest{})
		return err
	})
}

type streamConnFixture struct {
	*streamOpenerFixture
	node  *remoteNode
	peer  *remotePeer
	pool  streampool.StreamPool
	ended chan struct{}
}

func newStreamConnFixture(t *testing.T, onStream func(stream objectStream) error) *streamConnFixture {
	t.Helper()
	fx := &streamConnFixture{
		streamOpenerFixture: newStreamOpenerFixture(t),
		node:                &remoteNode{TestServer: rpctest.NewTestServer(), onStream: onStream},
		ended:               make(chan struct{}, 1),
	}
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(fx.node.TestServer, fx.node))
	fx.pool = streampool.NewStreamPool(fx.opener, streampool.StreamConfig{DialQueueWorkers: 1, DialQueueSize: 10},
		streampool.WithStreamCloseHook(func(uint32, string, []string) { fx.ended <- struct{}{} }))
	require.NoError(t, fx.pool.Run(context.Background()))

	connAtRemote, conn := rpctest.MultiConnPair("node", "remote")
	peerAtRemote, err := peer.NewPeer(connAtRemote, fx.node)
	require.NoError(t, err)
	p, err := peer.NewPeer(conn, rpctest.NewTestServer())
	require.NoError(t, err)
	fx.peer = &remotePeer{Peer: p}
	t.Cleanup(func() {
		_ = p.Close()
		_ = peerAtRemote.Close()
		_ = fx.pool.Close(context.Background())
	})
	return fx
}

// send sends a message over the open stream, or opens one
func (fx *streamConnFixture) send(t *testing.T, objectId string) {
	t.Helper()
	require.NoError(t, fx.pool.Send(context.Background(),
		&spacesyncproto.ObjectSyncMessage{SpaceId: testStreamSpaceId, ObjectId: objectId},
		func(context.Context) ([]peer.Peer, error) { return []peer.Peer{fx.peer}, nil },
	))
}

func (fx *streamConnFixture) waitEnded(t *testing.T) {
	t.Helper()
	select {
	case <-fx.ended:
	case <-time.After(streamTestTimeout):
		require.FailNow(t, "stream hasn't ended")
	}
}

func (fx *streamConnFixture) requireNoneTaken(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return fx.peer.taken() == 0 }, streamTestTimeout, 5*time.Millisecond,
		"sub connections taken by ended streams")
	assert.Zero(t, fx.peer.releasedOpen.Load(), "sub connections released before they were closed")
}

func TestStreamOpener_ReleasesStreamConn(t *testing.T) {
	// makes this node end the stream
	sendInvalid := func(stream objectStream) error {
		return stream.Send(&spacesyncproto.ObjectSyncMessage{SpaceId: "invalid"})
	}
	for _, tc := range []struct {
		name string
		// end ends the stream after its first message
		end func(stream objectStream) error
	}{
		{
			name: "remote node ends the stream",
			end:  func(objectStream) error { return nil },
		},
		{
			name: "remote node returns an error",
			end:  func(objectStream) error { return errors.New("failed") },
		},
		{
			name: "this node ends the stream",
			end: func(stream objectStream) error {
				if err := sendInvalid(stream); err != nil {
					return err
				}
				<-stream.Context().Done()
				return nil
			},
		},
		{
			name: "sub connection breaks",
			end: func(stream objectStream) error {
				transport, _ := drpcctx.Transport(stream.Context())
				return transport.Close()
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newStreamConnFixture(t, func(stream objectStream) error {
				if _, err := stream.Recv(); err != nil {
					return err
				}
				return tc.end(stream)
			})
			for range 15 {
				fx.send(t, "obj")
				fx.waitEnded(t)
			}
			fx.requireNoneTaken(t)
			assert.Eventually(t, func() bool { return fx.node.serving.Load() == 0 }, streamTestTimeout, 5*time.Millisecond,
				"sub connections of ended streams still served by the remote node")
		})
	}

	t.Run("stream can't be opened", func(t *testing.T) {
		fx := newStreamConnFixture(t, nil)
		// leaves an idle sub connection, which is handed out even if the context is done
		require.NoError(t, fx.peer.headSync(context.Background()))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, _, err := fx.opener.OpenStream(ctx, fx.peer)
		require.ErrorIs(t, err, context.Canceled)
		fx.requireNoneTaken(t)
	})

	t.Run("open stream keeps its sub connection", func(t *testing.T) {
		received := make(chan string, 2)
		var opened atomic.Int32
		fx := newStreamConnFixture(t, func(stream objectStream) error {
			opened.Add(1)
			for {
				msg, err := stream.Recv()
				if err != nil {
					return err
				}
				received <- msg.ObjectId
			}
		})
		for _, objectId := range []string{"obj1", "obj2"} {
			fx.send(t, objectId)
			select {
			case got := <-received:
				assert.Equal(t, objectId, got)
			case <-time.After(streamTestTimeout):
				require.FailNow(t, "message not received", objectId)
			}
		}
		assert.Equal(t, int32(1), opened.Load())
		assert.Equal(t, 1, fx.peer.taken())
	})

	t.Run("next call doesn't wait for the remote handler of an ended stream", func(t *testing.T) {
		busy := make(chan struct{})
		defer close(busy)
		fx := newStreamConnFixture(t, func(stream objectStream) error {
			if _, err := stream.Recv(); err != nil {
				return err
			}
			err := sendInvalid(stream)
			<-busy
			return err
		})
		fx.send(t, "obj")
		fx.waitEnded(t)
		fx.requireNoneTaken(t)
		ctx, cancel := context.WithTimeout(context.Background(), streamTestTimeout)
		defer cancel()
		require.NoError(t, fx.peer.headSync(ctx))
	})
}

// slowCloseConn is closed at once, like a drpc conn, but its Close returns only after finishClose
type slowCloseConn struct {
	drpc.Conn
	stream      drpc.Stream
	streamErr   error
	closed      chan struct{}
	finishClose chan struct{}
}

func (c *slowCloseConn) NewStream(context.Context, string, drpc.Encoding) (drpc.Stream, error) {
	return c.stream, c.streamErr
}

func (c *slowCloseConn) Closed() <-chan struct{} { return c.closed }

func (c *slowCloseConn) Close() error {
	close(c.closed)
	<-c.finishClose
	return nil
}

type slowClosePeer struct {
	rpctest.MockPeer
	conn     *slowCloseConn
	released atomic.Bool
}

func (p *slowClosePeer) AcquireDrpcConn(context.Context) (drpc.Conn, error) { return p.conn, nil }

func (p *slowClosePeer) ReleaseDrpcConn(context.Context, drpc.Conn) { p.released.Store(true) }

type ctxStream struct {
	drpc.Stream
	ctx context.Context
}

func (s ctxStream) Context() context.Context { return s.ctx }

func TestAcquireStreamConn_SlowClose(t *testing.T) {
	for _, tc := range []struct {
		name      string
		streamErr error
	}{
		{name: "stream ends"},
		{name: "stream can't be opened", streamErr: errors.New("failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				streamCtx, endStream := context.WithCancel(context.Background())
				p := &slowClosePeer{conn: &slowCloseConn{
					stream:      ctxStream{ctx: streamCtx},
					streamErr:   tc.streamErr,
					closed:      make(chan struct{}),
					finishClose: make(chan struct{}),
				}}
				conn, err := AcquireStreamConn(context.Background(), p)
				require.NoError(t, err)
				// returns while the close is stalled; waiting for it here is a deadlock
				_, err = conn.NewStream(context.Background(), "", nil)
				require.ErrorIs(t, err, tc.streamErr)
				endStream()

				synctest.Wait()
				assert.False(t, p.released.Load(), "sub connection released while it was closing")
				close(p.conn.finishClose)
				synctest.Wait()
				assert.True(t, p.released.Load(), "closed sub connection not released")
			})
		})
	}
}
