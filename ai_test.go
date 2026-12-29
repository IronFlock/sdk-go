package ironflock

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ironflock/sdk-go/wamp"
)

// AI conversations of an app: CreateConversation, SendPrompt,
// CancelConversation and CallContextFrom. The three calls go to
// sys.ai.conversation.* on the app's own realm with one object argument,
// ride out a platform restart like the table operations, and return the
// platform's WAMP refusals. The call context is read from the INVOCATION
// detail x_ironflock_trace, which the platform sets on the tool calls of its
// AI agents (wamp's TestInvocationDetailsReachTheHandler checks that the
// detail arrives over the wire).

var (
	testTrace  = map[string]any{"conversation_id": "conv-1", "agent": "case", "account_id": "17"}
	otherTrace = map[string]any{"conversation_id": "conv-2", "agent": "planner", "account_id": "18"}
)

func TestCreateConversation(t *testing.T) {
	f := flock(t, WithReconnectWindow(7*time.Second))
	answer(f.own, map[string]any{"conversation_id": "conv-9"})
	id, err := f.CreateConversation(bg, 1234, "case", nil)
	if err != nil || id != "conv-9" {
		t.Fatalf("CreateConversation: %q, %v", id, err)
	}
	want := fakeCall{
		Procedure: "sys.ai.conversation.create",
		Args:      []any{map[string]any{"user": int64(1234), "agent": "case"}},
		Window:    7 * time.Second,
	}
	if got := f.own.lastCall(t); !reflect.DeepEqual(got, want) {
		t.Errorf("call %#v\nwant %#v", got, want)
	}

	// Empty options send nothing more.
	if _, err := f.CreateConversation(bg, 1234, "case", &ConversationOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := f.own.lastCall(t).Args; !reflect.DeepEqual(got, want.Args) {
		t.Errorf("args %#v, want %#v", got, want.Args)
	}
}

func TestCreateConversationSendsScopeAndContext(t *testing.T) {
	f := flock(t)
	answer(f.own, map[string]any{"conversation_id": "conv-9"})
	when := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	_, err := f.CreateConversation(bg, 1234, "case", &ConversationOptions{
		Scope:   map[string]any{"case_id": "C-1042", "opened": when},
		Context: map[string]any{"language": "de", "priority": 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []any{map[string]any{
		"user":    int64(1234),
		"agent":   "case",
		"scope":   map[string]any{"case_id": "C-1042", "opened": "2026-11-30T10:00:00Z"},
		"context": map[string]any{"language": "de", "priority": int64(2)},
	}}
	if got := f.own.lastCall(t).Args; !reflect.DeepEqual(got, want) {
		t.Errorf("args %#v\nwant %#v", got, want)
	}

	// An empty map is sent as an empty object, nil not at all.
	if _, err := f.CreateConversation(bg, 1234, "case", &ConversationOptions{Scope: map[string]any{}}); err != nil {
		t.Fatal(err)
	}
	want = []any{map[string]any{"user": int64(1234), "agent": "case", "scope": map[string]any{}}}
	if got := f.own.lastCall(t).Args; !reflect.DeepEqual(got, want) {
		t.Errorf("args %#v\nwant %#v", got, want)
	}
}

func TestCreateConversationValidation(t *testing.T) {
	f := flock(t)
	answer(f.own, map[string]any{"conversation_id": "conv-9"})
	cases := []struct {
		user  int
		agent string
		opts  *ConversationOptions
		want  string
	}{
		{1234, "", nil, "IronFlock assistant cannot be chosen"},
		{1234, "  ", nil, "IronFlock assistant cannot be chosen"},
		{0, "case", nil, "account key"},
		{-5, "case", nil, "account key"},
		{1234, "case", &ConversationOptions{Scope: map[string]any{"cb": func() {}}}, "scope cannot be sent"},
		{1234, "case", &ConversationOptions{Context: map[string]any{"ch": make(chan int)}}, "context cannot be sent"},
	}
	for _, c := range cases {
		id, err := f.CreateConversation(bg, c.user, c.agent, c.opts)
		if !errors.Is(err, ErrInvalidArgument) || id != "" || !strings.Contains(err.Error(), c.want) {
			t.Errorf("CreateConversation(%d, %q): %q, %v; want an invalid argument naming %q", c.user, c.agent, id, err, c.want)
		}
	}
	if n := len(f.own.allCalls()); n != 0 {
		t.Errorf("%d invalid calls reached the connection", n)
	}
}

func TestCreateConversationRefusals(t *testing.T) {
	f := flock(t)
	for _, uri := range []string{URIAINotAMember, URIAIAgentNotFound, URIAIRateLimited, URIAIUnavailable} {
		fail(f.own, wampErr(uri, "This account is not a member of the project."))
		_, err := f.CreateConversation(bg, 1234, "case", nil)
		var oerr *OperationError
		if WampURI(err) != uri || !errors.As(err, &oerr) || !strings.Contains(err.Error(), uri) {
			t.Errorf("%s: %v", uri, err)
		}
		if want := "createConversation() failed with WAMP error '" + uri + `' — ["This account is not a member of the project."]`; err.Error() != want {
			t.Errorf("message %q\nwant %q", err, want)
		}
	}
}

func TestCreateConversationNeedsAnID(t *testing.T) {
	f := flock(t)
	for _, reply := range []any{map[string]any{"success": true}, map[string]any{"conversation_id": ""},
		map[string]any{"conversation_id": int64(5)}, nil, int64(5)} {
		answer(f.own, reply)
		id, err := f.CreateConversation(bg, 1234, "case", nil)
		var oerr *OperationError
		if id != "" || !errors.As(err, &oerr) || !strings.Contains(err.Error(), "without a conversation ID") {
			t.Errorf("answer %#v: %q, %v", reply, id, err)
		}
	}
	// A bare ID is taken as it is.
	answer(f.own, "conv-7")
	if id, err := f.CreateConversation(bg, 1234, "case", nil); err != nil || id != "conv-7" {
		t.Errorf("bare ID: %q, %v", id, err)
	}
}

func TestAIProcedureNotServedNamesTheCause(t *testing.T) {
	f := flock(t)
	fail(f.own, wampErr(wamp.URINoSuchProcedure))
	_, err := f.CreateConversation(bg, 1234, "case", nil)
	want := "createConversation() failed: procedure 'sys.ai.conversation.create' is not registered. " +
		"The platform's AI service is not available."
	if err == nil || err.Error() != want {
		t.Errorf("error %v\nwant %q", err, want)
	}
	if WampURI(err) != wamp.URINoSuchProcedure || strings.Contains(err.Error(), "data backend") {
		t.Errorf("error %v", err)
	}
	_, err = f.SendPrompt(bg, "conv-1", "hi", nil)
	mustContain(t, err.Error(), "sendPrompt() failed: procedure 'sys.ai.conversation.send' is not registered", aiConversationHint)
	err = f.CancelConversation(bg, "conv-1")
	mustContain(t, err.Error(), "cancelConversation() failed: procedure 'sys.ai.conversation.cancel' is not registered", aiConversationHint)
}

func TestSendPromptWaitsByDefault(t *testing.T) {
	f := flock(t, WithReconnectWindow(7*time.Second))
	raw := map[string]any{
		"success": true, "response": "Two open cases.", "conversation_id": "conv-1",
		"tools_used": []any{"list_cases", int64(3), "count"},
		"usage":      map[string]any{"input_tokens": int64(1200), "output_tokens": 80.0, "model": "m-1"},
		"error":      nil,
	}
	answer(f.own, raw)
	reply, err := f.SendPrompt(bg, "conv-1", "How many open cases?", nil)
	if err != nil {
		t.Fatal(err)
	}
	want := &PromptReply{
		Success: true, Response: "Two open cases.", ConversationID: "conv-1",
		ToolsUsed: []string{"list_cases", "count"},
		Usage:     &PromptUsage{InputTokens: 1200, OutputTokens: 80, Model: "m-1"},
		Raw:       raw,
	}
	if !reflect.DeepEqual(reply, want) {
		t.Errorf("reply %#v\nwant %#v", reply, want)
	}
	wantCall := fakeCall{
		Procedure: "sys.ai.conversation.send",
		Args:      []any{map[string]any{"conversation_id": "conv-1", "text": "How many open cases?", "wait": true}},
		Window:    7 * time.Second,
	}
	if got := f.own.lastCall(t); !reflect.DeepEqual(got, wantCall) {
		t.Errorf("call %#v\nwant %#v", got, wantCall)
	}

	if _, err := f.SendPrompt(bg, "conv-1", "Go on.", &PromptOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := f.own.lastCall(t).Args[0].(map[string]any)["wait"]; got != true {
		t.Errorf("empty options: wait %v", got)
	}
}

func TestSendPromptNoWait(t *testing.T) {
	f := flock(t)
	raw := map[string]any{"success": true, "queued": true, "conversation_id": "conv-1"}
	answer(f.own, raw)
	reply, err := f.SendPrompt(bg, "conv-1", "Go on.", &PromptOptions{NoWait: true})
	if err != nil {
		t.Fatal(err)
	}
	if want := (&PromptReply{Success: true, Queued: true, ConversationID: "conv-1", Raw: raw}); !reflect.DeepEqual(reply, want) {
		t.Errorf("reply %#v\nwant %#v", reply, want)
	}
	if got, want := f.own.lastCall(t).Args, []any{map[string]any{"conversation_id": "conv-1", "text": "Go on.", "wait": false}}; !reflect.DeepEqual(got, want) {
		t.Errorf("args %#v, want %#v", got, want)
	}
}

func TestSendPromptReturnsWhatTheTurnGave(t *testing.T) {
	f := flock(t)
	cases := []struct {
		raw  map[string]any
		want PromptReply
	}{
		// An unsuccessful turn is an answer, not an error.
		{map[string]any{"success": false, "error": "cancelled", "conversation_id": "conv-1"},
			PromptReply{Error: "cancelled", ConversationID: "conv-1"}},
		// A queued prompt, handed back: no response.
		{map[string]any{"success": true, "queued": true, "outcome": "returned", "conversation_id": "conv-1"},
			PromptReply{Success: true, Queued: true, Outcome: "returned", ConversationID: "conv-1"}},
		// Strings and numbers are not booleans; other types are not texts.
		{map[string]any{"success": "true", "queued": int64(1), "response": int64(5), "tools_used": "x", "usage": "y"},
			PromptReply{}},
		{map[string]any{"usage": map[string]any{"input_tokens": -3.0, "output_tokens": "7"}},
			PromptReply{Usage: &PromptUsage{}}},
	}
	for _, c := range cases {
		answer(f.own, c.raw)
		reply, err := f.SendPrompt(bg, "conv-1", "Go on.", nil)
		if err != nil {
			t.Fatal(err)
		}
		c.want.Raw = c.raw
		if !reflect.DeepEqual(reply, &c.want) {
			t.Errorf("answer %#v:\n%#v\nwant %#v", c.raw, reply, &c.want)
		}
	}
}

func TestSendPromptRefusesAnAnswerThatIsNoObject(t *testing.T) {
	f := flock(t)
	for _, raw := range []any{"ok", nil, []any{map[string]any{"success": true}}} {
		answer(f.own, raw)
		reply, err := f.SendPrompt(bg, "conv-1", "hi", nil)
		var oerr *OperationError
		if reply != nil || !errors.As(err, &oerr) || !strings.Contains(err.Error(), "sendPrompt() failed: unexpected answer from the platform") {
			t.Errorf("answer %#v: %v, %v", raw, reply, err)
		}
	}
}

func TestSendPromptRefusals(t *testing.T) {
	f := flock(t)
	for _, uri := range []string{URIAIConversationNotFound, URIAIRateLimited} {
		fail(f.own, wampErr(uri))
		reply, err := f.SendPrompt(bg, "conv-1", "hi", nil)
		if reply != nil || WampURI(err) != uri {
			t.Errorf("%s: %v, %v", uri, reply, err)
		}
	}
}

// The router refuses the calls without a word to an app that signed in with the
// serial number alone: the message says what to do. It says nothing about the
// credential to an app that has one, and a refusal with a reason keeps it.
func TestConversationCallsOfAnAppThatMayNotCall(t *testing.T) {
	for _, c := range []struct {
		op, procedure string
		call          func(f *testFlock) error
	}{
		{"createConversation()", "sys.ai.conversation.create", func(f *testFlock) error {
			_, err := f.CreateConversation(bg, 1234, "case", nil)
			return err
		}},
		{"sendPrompt()", "sys.ai.conversation.send", func(f *testFlock) error {
			_, err := f.SendPrompt(bg, "conv-1", "hi", nil)
			return err
		}},
		{"cancelConversation()", "sys.ai.conversation.cancel", func(f *testFlock) error {
			return f.CancelConversation(bg, "conv-1")
		}},
	} {
		for _, r := range []struct {
			serial  bool
			refusal *wamp.Error
			want    string
		}{
			{true, wampErr(wamp.URINotAuthorized), " failed: the platform refuses the procedure '" + c.procedure +
				"' to this app, because its container signed in without a credential of its own (APP_AUTH_ID). " +
				"The device agent gives an app one from version 0.20.14: update the agent if it is older, " +
				"then restart the app."},
			{false, wampErr(wamp.URINotAuthorized), " failed with WAMP error 'wamp.error.not_authorized'"},
			{true, wampErr(wamp.URINotAuthorized, "callable only by the app's own containers"),
				` failed with WAMP error 'wamp.error.not_authorized' — ["callable only by the app's own containers"]`},
			{true, wampErr(wamp.URIAuthorizationFailed, "authorization temporarily unavailable"),
				` failed with WAMP error 'wamp.error.authorization_failed' — ["authorization temporarily unavailable"]`},
		} {
			f := flock(t)
			f.own.serialSignIn = r.serial
			fail(f.own, r.refusal)
			err := c.call(f)
			var oerr *OperationError
			if !errors.As(err, &oerr) || err.Error() != c.op+r.want || WampURI(err) != r.refusal.URI {
				t.Errorf("error %v\nwant %s%s", err, c.op, r.want)
			}
			if n := len(f.own.allCalls()); n != 1 {
				t.Errorf("%s: %d calls, want 1", c.op, n)
			}
		}
	}
}

func TestSendPromptValidation(t *testing.T) {
	f := flock(t)
	answer(f.own, map[string]any{"queued": true})
	for _, c := range [][2]string{{"", "hi"}, {"  ", "hi"}, {"conv-1", ""}, {"conv-1", "  "}} {
		if reply, err := f.SendPrompt(bg, c[0], c[1], nil); reply != nil || !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("SendPrompt(%q, %q): %v, %v", c[0], c[1], reply, err)
		}
	}
	if n := len(f.own.allCalls()); n != 0 {
		t.Errorf("%d invalid calls reached the connection", n)
	}
}

func TestCancelConversation(t *testing.T) {
	f := flock(t, WithReconnectWindow(7*time.Second))
	answer(f.own, map[string]any{"ok": true})
	if err := f.CancelConversation(bg, "conv-1"); err != nil {
		t.Fatal(err)
	}
	want := fakeCall{
		Procedure: "sys.ai.conversation.cancel",
		Args:      []any{map[string]any{"conversation_id": "conv-1"}},
		Window:    7 * time.Second,
	}
	if got := f.own.lastCall(t); !reflect.DeepEqual(got, want) {
		t.Errorf("call %#v\nwant %#v", got, want)
	}

	fail(f.own, wampErr(URIAIConversationNotFound))
	if err := f.CancelConversation(bg, "conv-1"); WampURI(err) != URIAIConversationNotFound {
		t.Errorf("refusal: %v", err)
	}

	calls := len(f.own.allCalls())
	if err := f.CancelConversation(bg, " "); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("blank ID: %v", err)
	}
	if len(f.own.allCalls()) != calls {
		t.Error("an invalid cancel reached the connection")
	}
}

// Only the owning app starts and drives its conversations, and has its own
// files transcribed.
func TestConsumedAppHasNoConversations(t *testing.T) {
	for _, name := range []string{"CreateConversation", "SendPrompt", "CancelConversation", "TranscribeFile"} {
		if _, found := reflect.TypeOf(&ConsumedApp{}).MethodByName(name); found {
			t.Errorf("ConsumedApp must not offer %s", name)
		}
	}
}

// ---------------------------------------------------------------------------
// CallContextFrom
// ---------------------------------------------------------------------------

// registeredHandler registers handler with RegisterDeviceFunction and
// returns the handler the connection invokes.
func registeredHandler(t *testing.T, f *testFlock, handler InvocationHandler) wamp.InvocationHandler {
	t.Helper()
	if _, err := f.RegisterDeviceFunction(bg, "create_case", handler); err != nil {
		t.Fatal(err)
	}
	regs := f.own.allRegs()
	return regs[len(regs)-1].Handler
}

// contextProbe registers a device function that reports the call context
// it sees, and returns a function that invokes it with ctx and inv as the
// connection does and returns that context.
func contextProbe(t *testing.T, f *testFlock) func(ctx context.Context, inv *Invocation) *CallContext {
	t.Helper()
	seen := make(chan *CallContext, 1)
	invoke := registeredHandler(t, f, func(ctx context.Context, _ *Invocation) (any, error) {
		seen <- CallContextFrom(ctx)
		return "ok", nil
	})
	return func(ctx context.Context, inv *Invocation) *CallContext {
		t.Helper()
		if value, err := invoke(ctx, inv); err != nil || value != "ok" {
			t.Fatalf("invoke: %#v, %v", value, err)
		}
		return recv(t, seen, "the call context")
	}
}

func TestOutsideAnyHandlerThereIsNoCallContext(t *testing.T) {
	if c := CallContextFrom(bg); c != nil {
		t.Errorf("context %#v", c)
	}
	//nolint:staticcheck // SA1012: a nil ctx is answered with nil, not a panic
	if c := CallContextFrom(nil); c != nil {
		t.Errorf("context of nil %#v", c)
	}
}

func TestAHandlerInvokedWithTheTraceGetsTheCallContext(t *testing.T) {
	f := flock(t)
	type seen struct {
		title       any
		direct      *CallContext
		derived     *CallContext
		inGoroutine *CallContext
	}
	got := make(chan seen, 1)
	invoke := registeredHandler(t, f, func(ctx context.Context, inv *Invocation) (any, error) {
		derived, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		inGoroutine := make(chan *CallContext, 1)
		go func() { inGoroutine <- CallContextFrom(derived) }()
		got <- seen{inv.Args[0], CallContextFrom(ctx), CallContextFrom(derived), <-inGoroutine}
		return "ok", nil
	})

	inv := &Invocation{Procedure: "10.12.20.DEV.create_case", Args: []any{"Pump leaks"},
		Kwargs: map[string]any{"priority": "high"}, Details: map[string]any{"x_ironflock_trace": testTrace, "caller_authrole": "app"}}
	value, err := invoke(bg, inv)
	if err != nil || value != "ok" {
		t.Fatalf("invoke: %v, %v", value, err)
	}
	s := recv(t, got, "what the handler saw")
	want := &CallContext{ConversationID: "conv-1", Agent: "case", AccountID: "17"}
	if s.title != "Pump leaks" || !reflect.DeepEqual(s.direct, want) || !reflect.DeepEqual(s.derived, want) ||
		!reflect.DeepEqual(s.inGoroutine, want) {
		t.Errorf("seen %#v, want %#v everywhere", s, want)
	}
	// The handler's arguments do not change.
	if !reflect.DeepEqual(inv.Args, []any{"Pump leaks"}) || !reflect.DeepEqual(inv.Kwargs, map[string]any{"priority": "high"}) {
		t.Errorf("invocation %#v", inv)
	}
	if c := CallContextFrom(bg); c != nil {
		t.Errorf("the context leaked past the call: %#v", c)
	}
}

func TestAHandlerInvokedWithoutTheTraceHasNoCallContext(t *testing.T) {
	probe := contextProbe(t, flock(t))
	for _, details := range []map[string]any{nil, {}, {"caller_authrole": "app"}} {
		if c := probe(bg, &Invocation{Details: details}); c != nil {
			t.Errorf("details %#v: %#v", details, c)
		}
	}
}

// The ctx the connection hands the handler is never one with a call context,
// but if it were, an invocation without the trace still has none: the call
// context is the invocation's own.
func TestAnAmbientCallContextDoesNotLeakIntoACallWithoutTheTrace(t *testing.T) {
	probe := contextProbe(t, flock(t))
	ambient := withCallContext(bg, &Invocation{Details: map[string]any{"x_ironflock_trace": testTrace}})
	if CallContextFrom(ambient) == nil {
		t.Fatal("no ambient context")
	}
	if c := probe(ambient, &Invocation{}); c != nil {
		t.Errorf("without the trace: %#v", c)
	}
	other := map[string]any{"x_ironflock_trace": otherTrace}
	if c, want := probe(ambient, &Invocation{Details: other}), (&CallContext{ConversationID: "conv-2", Agent: "planner", AccountID: "18"}); !reflect.DeepEqual(c, want) {
		t.Errorf("with another trace: %#v, want %#v", c, want)
	}
}

func TestCallsWithAndWithoutTheTraceDoNotMix(t *testing.T) {
	f := flock(t)
	started, release := make(chan struct{}, 3), make(chan struct{})
	type outcome struct {
		name string
		c    *CallContext
	}
	results := make(chan outcome, 3)
	invoke := registeredHandler(t, f, func(ctx context.Context, inv *Invocation) (any, error) {
		started <- struct{}{}
		<-release
		results <- outcome{inv.Args[0].(string), CallContextFrom(ctx)}
		return nil, nil
	})
	invocations := map[string]map[string]any{
		"traced": {"x_ironflock_trace": testTrace},
		"plain":  nil,
		"other":  {"x_ironflock_trace": otherTrace},
	}
	for name, details := range invocations {
		go func() { _, _ = invoke(bg, &Invocation{Args: []any{name}, Details: details}) }()
	}
	// Each handler reads its context only once all three run.
	for range invocations {
		recv(t, started, "a running handler")
	}
	close(release)
	want := map[string]*CallContext{
		"traced": {ConversationID: "conv-1", Agent: "case", AccountID: "17"},
		"plain":  nil,
		"other":  {ConversationID: "conv-2", Agent: "planner", AccountID: "18"},
	}
	for range invocations {
		r := recv(t, results, "a result")
		if !reflect.DeepEqual(r.c, want[r.name]) {
			t.Errorf("%s: %#v, want %#v", r.name, r.c, want[r.name])
		}
	}
}

// A connection started with the ctx of a call does not keep that call: the
// handlers it runs, also after a reconnect, get a ctx without a call context.
// The handler is registered on the connection itself, where nothing sets one.
// The connection does not hold on to the ctx either: once Start has returned,
// nothing reads a value of it, not even the dial of a reconnect.
func TestAConnectionStartedInACallHasNoCallContext(t *testing.T) {
	tr := newTestRouter(t, true)
	f := realFlock(t, tr)
	inCall := withCallContext(timeout(t, 10*time.Second), &Invocation{Details: map[string]any{"x_ironflock_trace": testTrace}})
	startCtx := &watchedCtx{Context: inCall}
	if err := f.Start(startCtx); err != nil {
		t.Fatal(err)
	}
	startCtx.reads.Store(0)
	seen := make(chan *CallContext, 1)
	if _, err := f.Connection().Register(inCall, "com.myapp.probe", func(ctx context.Context, _ *Invocation) (any, error) {
		seen <- CallContextFrom(ctx)
		return "ok", nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	caller := tr.local(t)
	probe := func(when string) {
		t.Helper()
		// The procedure is missing until the connection has registered it again.
		deadline := time.Now().Add(10 * time.Second)
		for {
			_, err := caller.Call(bg, "com.myapp.probe", nil, nil, nil, nil)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v", when, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if c := recv(t, seen, "the call context"); c != nil {
			t.Errorf("%s: %#v", when, c)
		}
	}
	probe("on the first connection")
	tr.ln.drop(false)
	probe("after a reconnect")
	if n := startCtx.reads.Load(); n != 0 {
		t.Errorf("the connection read %d values of the ctx of Start after it had returned", n)
	}
}

// watchedCtx counts the values read of it, also through a ctx derived from
// it.
type watchedCtx struct {
	context.Context
	reads atomic.Int32
}

func (c *watchedCtx) Value(key any) any {
	c.reads.Add(1)
	return c.Context.Value(key)
}

// What the platform might send and what CallContextFrom makes of it. The four
// SDKs have the same cases in the same order. A malformed value never fails
// the call: the handler still runs.
func TestWhatThePlatformSendsAndWhatTheHandlerReads(t *testing.T) {
	// with returns testTrace with key set to value.
	with := func(key string, value any) map[string]any {
		trace := maps.Clone(testTrace)
		trace[key] = value
		return trace
	}
	conv := func(agent, account string) *CallContext {
		return &CallContext{ConversationID: "conv-1", Agent: agent, AccountID: account}
	}
	probe := contextProbe(t, flock(t))
	for _, c := range []struct {
		name  string
		trace any
		want  *CallContext
	}{
		{"all three", testTrace, conv("case", "17")},
		{"no agent", map[string]any{"conversation_id": "conv-1", "account_id": "17"}, conv("", "17")},
		{"agent is empty", with("agent", ""), conv("", "17")},
		{"agent is a number", with("agent", int64(5)), conv("", "17")},
		{"no account", map[string]any{"conversation_id": "conv-1", "agent": "case"}, conv("case", "")},
		{"account is null", with("account_id", nil), conv("case", "")},
		{"account is empty", with("account_id", ""), conv("case", "")},
		{"account is a number", with("account_id", int64(17)), conv("case", "")},
		{"account is a boolean", with("account_id", true), conv("case", "")},
		{"account is a list", with("account_id", []any{"17"}), conv("case", "")},
		{"only a conversation", map[string]any{"conversation_id": "conv-1"}, conv("", "")},
		{"further keys", map[string]any{"conversation_id": "conv-1", "agent": "case", "account_id": "17",
			"role": "admin", "more": map[string]any{"account_id": "1"}}, conv("case", "17")},
		{"a text", "conv-1", nil},
		{"a number", int64(7), nil},
		{"a boolean", true, nil},
		{"a list", []any{"conv-1"}, nil},
		{"null", nil, nil},
		{"an empty object", map[string]any{}, nil},
		{"no conversation", map[string]any{"agent": "case", "account_id": "17"}, nil},
		{"conversation is null", with("conversation_id", nil), nil},
		{"conversation is empty", with("conversation_id", ""), nil},
		{"conversation is a number", with("conversation_id", int64(7)), nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := probe(bg, &Invocation{Details: map[string]any{"x_ironflock_trace": c.trace}})
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("%#v, want %#v", got, c.want)
			}
		})
	}
}

func TestCallContextFromReturnsACopy(t *testing.T) {
	f := flock(t)
	seen := make(chan *CallContext, 1)
	invoke := registeredHandler(t, f, func(ctx context.Context, _ *Invocation) (any, error) {
		CallContextFrom(ctx).AccountID = "1"
		seen <- CallContextFrom(ctx)
		return nil, nil
	})
	if _, err := invoke(bg, &Invocation{Details: map[string]any{"x_ironflock_trace": testTrace}}); err != nil {
		t.Fatal(err)
	}
	if c, want := recv(t, seen, "the call context"), (&CallContext{ConversationID: "conv-1", Agent: "case", AccountID: "17"}); !reflect.DeepEqual(c, want) {
		t.Errorf("%#v, want %#v", c, want)
	}
}

// What a handler returns is still converted when the trace is set.
func TestATracedHandlersResultIsStillConverted(t *testing.T) {
	f := flock(t)
	when := time.Date(2026, 11, 30, 12, 0, 0, 0, time.FixedZone("CET", 3600))
	invoke := registeredHandler(t, f, func(context.Context, *Invocation) (any, error) { return when, nil })
	value, err := invoke(bg, &Invocation{Details: map[string]any{"x_ironflock_trace": testTrace}})
	if err != nil || value != "2026-11-30T11:00:00Z" {
		t.Errorf("%#v, %v", value, err)
	}
}
