package peerassist

import (
	"context"
	"errors"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/tcp"
)

// joinRoomPatience bounds how long joinRoom keeps retrying a relay that
// refuses joins under its per-IP admission limit (croc relays allow 30
// joins per source IP per minute by default, and a classroom behind one
// NAT shares a single IP).
var joinRoomPatience = 2 * time.Minute

// joinRoom joins a relay room, waiting out admission rate limits instead of
// failing (which would make the tracker relink and spend more joins).
func joinRoom(ctx context.Context, relay, password, room string) (*comm.Comm, error) {
	deadline := time.Now().Add(joinRoomPatience)
	delay := 2 * time.Second
	for {
		c, _, _, _, err := tcp.ConnectToTCPServerControlContext(ctx, relay, password, room, 30*time.Second)
		if err == nil || !errors.Is(err, tcp.ErrAdmissionLimited) || time.Now().Add(delay).After(deadline) {
			return c, err
		}
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		delay = min(2*delay, 16*time.Second)
	}
}
