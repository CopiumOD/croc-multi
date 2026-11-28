package grouptransfer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/schollz/croc/v11/src/croc"
)

// errJoinTimeout marks a receiver that never completed PAKE in time.
var errJoinTimeout = errors.New("receiver did not join in time")

// runPeer owns one receiver from its first session to a terminal state.
// Nothing here touches another receiver: a failure ends in this function.
func (m *Manager) runPeer(ctx context.Context, p *PeerSession) {
	var acquired []string
	if m.source != nil {
		for _, path := range m.sourcePaths() {
			if err := m.source.Acquire(path); err == nil {
				acquired = append(acquired, path)
			}
		}
	}
	defer func() {
		for _, path := range acquired {
			_ = m.source.Release(path)
		}
		m.sched.Unregister(p.id)
	}()

	for {
		attempt := p.beginAttempt()
		err := m.runAttempt(ctx, p)
		if err == nil {
			m.transition(p, Completed, nil)
			return
		}
		if ctx.Err() != nil {
			m.transition(p, Failed, fmt.Errorf("cancelled: %w", err))
			return
		}
		if errors.Is(err, errJoinTimeout) || attempt > m.cfg.MaxRetries {
			m.transition(p, Failed, err)
			return
		}
		m.transition(p, Disconnected, err)
		select {
		case <-time.After(m.cfg.RetryDelay):
		case <-ctx.Done():
			m.transition(p, Failed, fmt.Errorf("cancelled while disconnected: %w", err))
			return
		}
	}
}

// runAttempt runs one croc sender session for p. A panic inside croc is
// turned into an error so it cannot take down the rest of the group.
func (m *Manager) runAttempt(ctx context.Context, p *PeerSession) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("session panic: %v", r)
		}
	}()
	attemptCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	timedOut := make(chan struct{})
	if m.cfg.JoinTimeout > 0 {
		timer := time.AfterFunc(m.cfg.JoinTimeout, func() {
			if s := p.currentState(); s == Waiting || s == Disconnected {
				close(timedOut)
				cancel()
			}
		})
		defer timer.Stop()
	}

	client, err := croc.NewCtx(attemptCtx, m.sessionOptions(p))
	if err != nil {
		return err
	}
	// Every session gets its own copy: croc writes hashes into the slice.
	files := append([]croc.FileInfo(nil), m.files...)
	folders := append([]croc.FileInfo(nil), m.emptyFolders...)
	err = client.Send(files, folders, m.totalFolders)
	select {
	case <-timedOut:
		return errJoinTimeout
	default:
	}
	if err == nil && attemptCtx.Err() != nil {
		err = attemptCtx.Err()
	}
	return err
}
