package croc

import (
	"context"
	"errors"
	"os"
	"time"
)

// GroupStage names a point in a sender session's lifecycle that a group
// coordinator may want to observe.
type GroupStage string

const (
	// GroupStageSecured: PAKE finished and the session key is in place.
	GroupStageSecured GroupStage = "secured"
	// GroupStageReady: the receiver accepted the offer and asked for data.
	GroupStageReady GroupStage = "ready"
	// GroupStageTransferring: the sender started streaming file data.
	GroupStageTransferring GroupStage = "transferring"
	// GroupStageCompleted: the receiver confirmed the transfer.
	GroupStageCompleted GroupStage = "completed"
)

// ErrNotShared is returned by GroupHooks.ReadAt when it does not serve the
// requested path; the session then reads from its own file handle.
var ErrNotShared = errors.New("path is not served by the shared source")

// GroupHooks lets one coordinator (src/grouptransfer) run many independent
// sender Clients that share resources. Every field is optional; a Client
// without hooks behaves exactly like upstream croc.
//
// Each Client still runs its own PAKE, derives its own key and encrypts
// every chunk with its own AEAD: hooks only see plaintext lengths, never
// keys or ciphertext.
type GroupHooks struct {
	// AcquireSend blocks until the group bandwidth scheduler allows this
	// session to send n more plaintext bytes. It runs before the per-session
	// ThrottleUpload limiter, so a group limit and a session limit compose.
	AcquireSend func(ctx context.Context, n int) error

	// OnChunkSent reports n plaintext bytes written to a data connection.
	OnChunkSent func(n int)

	// OnStage reports lifecycle transitions (each stage at most once per
	// reconnect attempt).
	OnStage func(stage GroupStage)

	// ReadAt, when set, serves chunk reads from a source shared by every
	// session. Return ErrNotShared to fall back to the session's own file.
	ReadAt func(path string, p []byte, off int64) (int, error)

	// PrepareFile memoises per-file preparation (content hash and the
	// compression decision) so a group hashes each file once instead of
	// once per receiver. compute does the real work.
	PrepareFile func(key PrepareKey, compute func() (hash []byte, compressed bool, err error)) (hash []byte, compressed bool, err error)
}

// PrepareKey identifies one preparation result. A changed size, mode or
// modification time yields a different key, so a stale hash is never reused.
type PrepareKey struct {
	Path       string
	Algorithm  string
	Size       int64
	ModTime    time.Time
	Mode       os.FileMode
	NoCompress bool
}

func (c *Client) groupHooks() *GroupHooks { return c.Options.Group }

func (c *Client) groupStage(stage GroupStage) {
	if h := c.groupHooks(); h != nil && h.OnStage != nil && c.Options.IsSender {
		h.OnStage(stage)
	}
}

func (c *Client) groupAcquire(ctx context.Context, n int) error {
	if h := c.groupHooks(); h != nil && h.AcquireSend != nil {
		return h.AcquireSend(ctx, n)
	}
	return nil
}

func (c *Client) groupChunkSent(n int) {
	if h := c.groupHooks(); h != nil && h.OnChunkSent != nil {
		h.OnChunkSent(n)
	}
}

// groupReadAt reads through the shared source when one serves this file.
func (c *Client) groupReadAt(f *os.File, p []byte, off int64) (int, error) {
	if h := c.groupHooks(); h != nil && h.ReadAt != nil {
		n, err := h.ReadAt(f.Name(), p, off)
		if !errors.Is(err, ErrNotShared) {
			return n, err
		}
	}
	return f.ReadAt(p, off)
}

// attemptContext returns a context that ends with the client or the attempt.
func (c *Client) attemptContext(attempt *transferAttemptState) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(c.stop.ctx)
	if attempt == nil {
		return ctx, cancel
	}
	done := attempt.contextDone()
	go func() {
		select {
		case <-done:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}
