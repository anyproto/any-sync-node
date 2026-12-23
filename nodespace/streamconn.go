package nodespace

import (
	"context"

	"github.com/anyproto/any-sync/net/peer"
	"storj.io/drpc"
)

// AcquireStreamConn takes a sub connection of p for one long-lived stream, which the caller
// must open right away. The sub connection is closed and released when the stream ends,
// whoever ends it, or when it can't be opened. Otherwise it would count as taken for as long
// as the peer is in use, and each one over ten delays every new one to that peer by 100 ms.
func AcquireStreamConn(ctx context.Context, p peer.Peer) (drpc.Conn, error) {
	conn, err := p.AcquireDrpcConn(ctx)
	if err != nil {
		return nil, err
	}
	return streamConn{Conn: conn, release: func() {
		// closed first, so that it isn't reused: the remote serves no other call on it until
		// its handler of the ended stream returns, and that handler can be busy for long
		_ = conn.Close()
		p.ReleaseDrpcConn(ctx, conn)
	}}, nil
}

type streamConn struct {
	drpc.Conn
	release func()
}

func (c streamConn) NewStream(ctx context.Context, rpc string, enc drpc.Encoding) (drpc.Stream, error) {
	stream, err := c.Conn.NewStream(ctx, rpc, enc)
	if err != nil {
		// closing can block on a stalled transport
		go c.release()
		return nil, err
	}
	// the context is done when the stream has ended and its last read and write are over
	context.AfterFunc(stream.Context(), c.release)
	return stream, nil
}
