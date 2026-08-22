package resume_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"eventpush/internal/fanout"
	"eventpush/internal/metric"
	"eventpush/internal/model"
	"eventpush/internal/resume"
	"eventpush/internal/session"
	"eventpush/internal/subscription"
)

type gateSource struct {
	started chan struct{}
	release chan struct{}
	events  []model.Event
}

func (g *gateSource) Since(after int64) ([]model.Event, error) {
	select {
	case g.started <- struct{}{}:
	default:
	}
	<-g.release
	return g.events, nil
}

type orderConn struct {
	mu      sync.Mutex
	started chan struct{}
	release chan struct{}
	first   bool
	records []int64
}

func newOrderConn() *orderConn {
	return &orderConn{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
		first:   true,
	}
}

func (c *orderConn) WriteMessage(kind int, data []byte) error {
	parts := strings.SplitN(string(data), "|", 2)
	seq, _ := strconv.ParseInt(parts[0], 10, 64)
	c.mu.Lock()
	first := c.first
	if first {
		c.first = false
	}
	c.mu.Unlock()
	if first {
		select {
		case c.started <- struct{}{}:
		default:
		}
		<-c.release
	}
	c.mu.Lock()
	c.records = append(c.records, seq)
	c.mu.Unlock()
	return nil
}

func (c *orderConn) ReadMessage() (int, []byte, error) {
	return 0, nil, errors.New("closed")
}

func (c *orderConn) Close() error { return nil }

func (c *orderConn) RemoteAddr() string { return "test" }

func (c *orderConn) SetReadDeadline(time.Time) error { return nil }

func (c *orderConn) Sequences() []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]int64, len(c.records))
	copy(out, c.records)
	return out
}

func TestResumeEventsOrderedBeforeLive(t *testing.T) {
	src := &gateSource{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
		events:  make([]model.Event, 5),
	}
	for i := range src.events {
		src.events[i] = model.NewEvent("t", []byte(fmt.Sprintf("r%d", i+1)))
		src.events[i].Sequence = int64(i + 1)
	}

	topics := subscription.NewTopicRegistry()
	sessions := session.NewSessionRegistry()
	metrics := metric.New()
	f := fanout.New(topics, sessions, metrics)
	oc := newOrderConn()
	sid := model.SessionID("s1")
	sess := sessions.Bind(sid, oc, session.DefaultConfig())
	topics.Subscribe(sid, "t")
	r := resume.New(src)

	replayDone := make(chan error, 1)
	go func() {
		replayDone <- r.Replay(sess)
	}()

	select {
	case <-src.started:
	case <-time.After(3 * time.Second):
		t.Fatal("replay did not start fetching")
	}

	live := model.NewEvent("t", []byte("live"))
	live.Sequence = 6
	if err := f.Dispatch(context.Background(), "t", []model.Event{live}); err != nil {
		t.Fatal(err)
	}

	close(src.release)
	select {
	case err := <-replayDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("replay did not finish")
	}

	select {
	case <-oc.started:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not start the first frame")
	}
	close(oc.release)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(oc.Sequences()) >= 6 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	seqs := oc.Sequences()
	if len(seqs) != 6 {
		t.Fatalf("records = %d, want 6: %v", len(seqs), seqs)
	}
	for i, seq := range seqs {
		if seq != int64(i+1) {
			t.Fatalf("replay and live events arrived out of order: %v", seqs)
		}
	}
}
