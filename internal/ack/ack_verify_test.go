package ack_test

import (
	"errors"
	"testing"
	"time"

	"eventpush/internal/model"
	"eventpush/internal/session"
)

type quietConn struct{}

func (quietConn) WriteMessage(int, []byte) error          { return nil }
func (quietConn) ReadMessage() (int, []byte, error)       { return 0, nil, errors.New("closed") }
func (quietConn) Close() error                            { return nil }
func (quietConn) RemoteAddr() string                      { return "test" }
func (quietConn) SetReadDeadline(time.Time) error         { return nil }

func TestAckStateResetOnReconnect(t *testing.T) {
	cfg := session.DefaultConfig()
	sess := session.New(model.SessionID("client-1"), quietConn{}, cfg)
	for i := 1; i <= 5; i++ {
		ev := model.NewEvent("orders/created", []byte("x"))
		ev.Sequence = int64(i)
		if err := sess.Deliver(ev); err != nil {
			t.Fatal(err)
		}
	}
	sess.Confirm(5)
	if got := sess.Acked(); got != 5 {
		t.Fatalf("acked before reconnect = %d, want 5", got)
	}
	sess.Reconnect(quietConn{})
	if got := sess.Acked(); got != 0 {
		t.Fatalf("reconnect reused stale confirmation state: acked=%d, want 0", got)
	}
}
