package wamp

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ironflock/nexus/v3/client"
	nxwamp "github.com/ironflock/nexus/v3/wamp"
	"github.com/ironflock/sdk-go/internal/wampx"
)

// A call with an answer limit (wampx.WithAnswerLimit) fails when its answer
// does not come in time, and is not sent again: it may have run.
func TestAnswerLimitEndsTheCall(t *testing.T) {
	tr := newTestRouter(t, true)
	c, _ := startTestConn(t, tr)
	var calls atomic.Int32
	cancelled := make(chan struct{}, 1)
	if err := tr.local(t).Register("slow.proc", func(ctx context.Context, _ *nxwamp.Invocation) client.InvokeResult {
		calls.Add(1)
		<-ctx.Done()
		cancelled <- struct{}{}
		return client.InvokeResult{Err: nxwamp.ErrCanceled}
	}, nil); err != nil {
		t.Fatal(err)
	}
	ctx := wampx.WithAnswerLimit(ctxTimeout(t, 10*time.Second), 50*time.Millisecond)
	_, err := c.Call(ctx, "slow.proc", nil, nil, nil, 5*time.Second)
	const want = "no answer within 0.05 s. The call was sent, so it may still run"
	if err == nil || err.Error() != want || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v, want %q", err, want)
	}
	recv(t, cancelled, "the cancel of the call")
	time.Sleep(200 * time.Millisecond) // several pauses between retries
	if n := calls.Load(); n != 1 {
		t.Errorf("%d calls, want 1", n)
	}
	if !c.IsOpen() {
		t.Error("the connection is gone")
	}
}

// Only the wait for the answer counts: not the wait for a session, and not
// the pauses and refusals of attempts that reached no handler.
func TestAnswerLimitCountsFromEachCallSent(t *testing.T) {
	tr := newTestRouter(t, false) // no realm yet: no session
	c, _ := newTestConn(t, tr)
	go func() { _ = c.Start(context.Background()) }()
	const limit = 300 * time.Millisecond
	ctx := wampx.WithAnswerLimit(ctxTimeout(t, 20*time.Second), limit)
	answered := make(chan error, 1)
	go func() {
		_, err := c.Call(ctx, "late.proc", nil, nil, nil, 15*time.Second)
		answered <- err
	}()
	time.Sleep(limit + 100*time.Millisecond)
	noRecv(t, answered, "an answer without a session")
	tr.addRealm()
	time.Sleep(limit + 100*time.Millisecond) // nobody serves the procedure: retried
	noRecv(t, answered, "an answer without a callee")
	if err := tr.local(t).Register("late.proc", func(context.Context, *nxwamp.Invocation) client.InvokeResult {
		return client.InvokeResult{Args: nxwamp.List{"done"}}
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err := recv(t, answered, "the answer"); err != nil {
		t.Errorf("Call: %v", err)
	}
}

// The caller's own ctx ends the wait as without a limit.
func TestAnswerLimitKeepsTheCallersContext(t *testing.T) {
	tr := newTestRouter(t, true)
	c, _ := startTestConn(t, tr)
	if err := tr.local(t).Register("slow.proc", func(ctx context.Context, _ *nxwamp.Invocation) client.InvokeResult {
		<-ctx.Done()
		return client.InvokeResult{Err: nxwamp.ErrCanceled}
	}, nil); err != nil {
		t.Fatal(err)
	}
	ctx := wampx.WithAnswerLimit(ctxTimeout(t, 50*time.Millisecond), time.Minute)
	if _, err := c.Call(ctx, "slow.proc", nil, nil, nil, 0); err != context.DeadlineExceeded { //nolint:errorlint // ctx's own error
		t.Errorf("error %v, want ctx's own", err)
	}
}
