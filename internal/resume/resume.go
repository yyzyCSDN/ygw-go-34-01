// Package resume replays missed events into a session after a
// reconnect, preserving the global event order with live traffic.
package resume

import (
	"errors"

	"eventpush/internal/session"
)

// ErrAlreadyReplaying is returned when a replay window is already open.
var ErrAlreadyReplaying = errors.New("replay window is already open")

// Resumer fetches missed events and feeds them through the session
// replay window.
type Resumer struct {
	source EventSource
}

// New creates a resumer over the given event source.
func New(source EventSource) *Resumer {
	return &Resumer{source: source}
}

// Replay replays every committed event after the session's confirmed
// position. The whole replay runs inside the session's replay window so
// every live event that arrives in the meantime is buffered behind the
// replayed events: replay events are enqueued first and only then is the
// buffered live traffic flushed. This merges the replay and live paths
// into a single ordered delivery path where old events always precede
// new ones.
func (r *Resumer) Replay(sess *session.Session) error {
	return ReplayWindow(sess, func() error {
		events, err := r.fetchSince(sess.ResumeFrom())
		if err != nil {
			return err
		}
		for _, ev := range events {
			if err := sess.ReplayWrite(ev); err != nil {
				return err
			}
		}
		return nil
	})
}
