package nodespace

import (
	"context"
	"errors"
	"strings"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/net/streampool/streamhandler"
	"github.com/anyproto/any-sync/nodeconf"
	"go.uber.org/zap"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-node/nodestorage"
)

const maxSpaceIdLen = 256

var (
	errUnexpectedMessage = errors.New("unexpected message")
	errInvalidSpaceId    = errors.New("invalid space id")
)

// NewStreamOpener creates the inbound object-sync stream handler.
func NewStreamOpener() streamhandler.StreamHandler {
	return &streamOpener{}
}

type streamOpener struct {
	streamPool  streampool.StreamPool
	spaceGetter Service
	auth        auth.AuthService
	nodeConf    nodeconf.Service
	notifier    WriteDeniedNotifier
}

func (s *streamOpener) Init(a *app.App) (err error) {
	s.streamPool = a.MustComponent(streampool.CName).(streampool.StreamPool)
	s.spaceGetter = a.MustComponent(CName).(Service)
	s.auth = a.MustComponent(auth.CName).(auth.AuthService)
	s.nodeConf = a.MustComponent(nodeconf.CName).(nodeconf.Service)
	s.notifier, _ = a.Component(syncdeps.CNameWriteGate).(WriteDeniedNotifier)
	return
}

func (s *streamOpener) Name() (name string) {
	return streamhandler.CName
}

func (s *streamOpener) OpenStream(ctx context.Context, p peer.Peer) (stream drpc.Stream, tags []string, queueSize int, err error) {
	log.DebugCtx(ctx, "open outgoing stream", zap.String("peerId", p.Id()))
	ctx = peer.CtxWithPeerId(ctx, p.Id())
	conn, err := AcquireStreamConn(ctx, p)
	if err != nil {
		return
	}
	if stream, err = spacesyncproto.NewDRPCSpaceSyncClient(conn).ObjectSyncStream(ctx); err != nil {
		log.WarnCtx(ctx, "open outgoing stream error", zap.String("peerId", p.Id()), zap.Error(err))
		return
	}
	log.DebugCtx(ctx, "outgoing stream opened", zap.String("peerId", p.Id()))
	queueSize = 500
	return
}

func (s *streamOpener) HandleMessage(peerCtx context.Context, peerId string, msg drpc.Message) (err error) {
	syncMsg, ok := msg.(*objectmessages.HeadUpdate)
	if !ok {
		err = errUnexpectedMessage
		return
	}
	if syncMsg.WriteDenied() != nil {
		objectmessages.FreeHeadUpdate(syncMsg)
		return nil
	}
	spaceId := syncMsg.SpaceId()
	if spaceId == "" {
		var msg = &spacesyncproto.SpaceSubscription{}
		err = msg.UnmarshalVT(syncMsg.Bytes)
		objectmessages.FreeHeadUpdate(syncMsg)
		if err != nil {
			return
		}
		log.InfoCtx(peerCtx, "got subscription message", zap.Strings("spaceIds", msg.SpaceIds))
		if msg.Action == spacesyncproto.SpaceSubscriptionAction_Subscribe {
			return s.streamPool.AddTagsCtx(peerCtx, msg.SpaceIds...)
		} else {
			return s.streamPool.RemoveTagsCtx(peerCtx, msg.SpaceIds...)
		}
	}
	if !isValidSpaceId(spaceId) {
		objectmessages.FreeHeadUpdate(syncMsg)
		return errInvalidSpaceId
	}
	if !s.auth.IsAllow(peerCtx, auth.Action{
		SpaceId: spaceId,
		Op:      "objectSyncStream",
		Perm:    authproto.Permission_SyncWrite,
	}) {
		if s.notifier != nil {
			s.notifier.NotifyWriteDenied(peerCtx, spaceId)
		}
		objectmessages.FreeHeadUpdate(syncMsg)
		return nil
	}
	// The stream carries every space of the peer, and an error returned here closes it.
	sp, err := s.spaceGetter.GetSpace(peerCtx, spaceId)
	if err != nil {
		objectmessages.FreeHeadUpdate(syncMsg)
		if s.isCheapFailure(spaceId, err) {
			return nil
		}
		return err
	}
	if err = sp.HandleMessage(peerCtx, syncMsg); err != nil {
		log.InfoCtx(peerCtx, "head update dropped", zap.String("spaceId", spaceId), zap.Error(err))
	}
	return nil
}

// isCheapFailure reports whether the node knew at once that it can't load the space: then only the message is dropped.
// Any other failed load can take long, and every queued message of the space would repeat it while the other spaces
// of the stream wait.
func (s *streamOpener) isCheapFailure(spaceId string, err error) bool {
	if errors.Is(err, nodestorage.ErrStatusRefused) || errors.Is(err, errDeletedSpace) {
		return true
	}
	// compared directly: a space that fails to start wraps the error. A node that isn't an owner has asked the owners.
	return err == spacesyncproto.ErrSpaceMissing && s.nodeConf.IsResponsible(spaceId)
}

func (s *streamOpener) NewReadMessage() drpc.Message {
	return &objectmessages.HeadUpdate{}
}

func isValidSpaceId(spaceId string) bool {
	if len(spaceId) == 0 || len(spaceId) > maxSpaceIdLen {
		return false
	}
	dot := strings.IndexByte(spaceId, '.')
	if dot <= 0 || dot == len(spaceId)-1 {
		return false
	}
	return isASCIIAlphaNum(spaceId[:dot]) && isASCIIAlphaNum(spaceId[dot+1:])
}

func isASCIIAlphaNum(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}
