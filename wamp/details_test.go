package wamp

import (
	"context"
	"reflect"
	"testing"
	"time"

	nxwamp "github.com/ironflock/nexus/v3/wamp"
)

// The details of an INVOCATION reach the handler as the router sent them,
// over the msgpack WebSocket: also details the WAMP client does not know,
// such as x_ironflock_trace, which the platform sets on the tool calls of
// its AI agents (ironflock.CallContextFrom reads it), with nested objects as
// map[string]any.
func TestInvocationDetailsReachTheHandler(t *testing.T) {
	tr := newTestRouter(t, true)
	const procedure = "10.12.20.DEV.create_case"
	trace := nxwamp.Dict{"conversation_id": "conv-1", "agent": "case", "account_id": "17"}
	tr.injectAfter(func(msg nxwamp.Message) []nxwamp.Message {
		registered, ok := msg.(*nxwamp.Registered)
		if !ok {
			return nil
		}
		return []nxwamp.Message{&nxwamp.Invocation{
			Request:      4711,
			Registration: registered.Registration,
			Details:      nxwamp.Dict{"x_ironflock_trace": trace, "caller_authrole": "app", "procedure": procedure},
			Arguments:    nxwamp.List{"Pump leaks"},
		}}
	})
	c, _ := startTestConn(t, tr)
	invocations := make(chan *Invocation, 1)
	if _, err := c.Register(ctxTimeout(t, 5*time.Second), procedure, func(_ context.Context, inv *Invocation) (any, error) {
		invocations <- inv
		return "ok", nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	inv := recv(t, invocations, "the injected invocation")
	want := map[string]any{
		"x_ironflock_trace": map[string]any{"conversation_id": "conv-1", "agent": "case", "account_id": "17"},
		"caller_authrole":   "app",
		"procedure":         procedure,
	}
	if !reflect.DeepEqual(inv.Details, want) {
		t.Errorf("details %#v\nwant %#v", inv.Details, want)
	}
	if !reflect.DeepEqual(inv.Args, []any{"Pump leaks"}) || inv.Procedure != procedure {
		t.Errorf("invocation %#v", inv)
	}
}
