package ironflock

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/ironflock/sdk-go/internal/jsontext"
	"github.com/ironflock/sdk-go/internal/wampx"
	"github.com/ironflock/sdk-go/wamp"
)

// The procedures of AI conversations, which the platform serves on every
// app realm. Each takes one object; the platform adds the project, the app
// and the stage from the realm.
const (
	aiCreateProcedure = "sys.ai.conversation.create"
	aiSendProcedure   = "sys.ai.conversation.send"
	aiCancelProcedure = "sys.ai.conversation.cancel"
)

// traceDetail is the INVOCATION detail in which the platform names the AI
// conversation a device function is called for: {"conversation_id": ...,
// "agent": ..., "account_id": ...}. The platform sets it on the tool calls of
// its AI agents.
const traceDetail = "x_ironflock_trace"

// ConversationOptions are the optional parts of a conversation that
// CreateConversation starts. Values are converted like any payload (see
// Kwargs). A nil map is not sent.
type ConversationOptions struct {
	// Scope holds values that describe what the conversation is about, e.g.
	// {"case_id": "C-1042"}. They are stored with the conversation (column
	// scope of ai-conversations).
	Scope map[string]any
	// Context is further information for the agent, passed along with the
	// conversation. Context["language"] (e.g. "de") sets the conversation's
	// language; the default is "en".
	Context map[string]any
}

// PromptOptions configure SendPrompt.
type PromptOptions struct {
	// NoWait returns at once, with Queued true, instead of waiting for the
	// end of the agent's turn. Follow the conversation in the tables
	// ai-conversations and ai-messages.
	NoWait bool
}

// PromptUsage is what the agent's turn used.
type PromptUsage struct {
	InputTokens  int64
	OutputTokens int64
	Model        string
}

// PromptReply is the platform's answer to SendPrompt:
//
//   - waited, the turn ran: Success, Response (the agent's answer),
//     ConversationID, ToolsUsed, Usage and Error, when the agent's turn
//     ends. A turn that ends with a question leaves the conversation
//     WAITING; answer it with the next prompt. A turn that failed or was
//     cancelled has Success false and an Error.
//   - waited while a turn runs already: the prompt is queued for that turn:
//     Success and Queued true, no Response. Outcome "returned" means the
//     prompt was handed back without being taken: send it again.
//   - NoWait: at once, Success and Queued true.
//
// The fields are read defensively: a flag is set only by the boolean true, a
// text only by a string. Raw is the answer as the platform sent it, with
// whatever else it carries.
type PromptReply struct {
	Success bool
	// Response is the agent's answer; "" when the prompt was only queued
	// (Raw tells an absent response from an empty one).
	Response       string
	ConversationID string
	// ToolsUsed names the tools the agent called in the turn.
	ToolsUsed []string
	// Usage is nil when the answer carries none (a queued prompt).
	Usage *PromptUsage
	// Error is why a turn failed, e.g. "cancelled"; "" when none.
	Error  string
	Queued bool
	// Outcome is what became of a queued prompt, e.g. "returned".
	Outcome string
	// Raw is the platform's answer as sent.
	Raw map[string]any
}

// CreateConversation starts an AI conversation that belongs to this app and
// returns its ID. It calls sys.ai.conversation.create on the app's realm;
// the platform takes the project, the app and the stage from the app's
// connection. The conversation appears in the app's table ai-conversations
// with origin "sdk", and only this app, in the same stage, can send prompts
// to it (SendPrompt) or cancel it (CancelConversation). agent must be one of
// the app's own agents (its ai-template.yml); the IronFlock assistant cannot
// be chosen.
//
// The conversation runs on behalf of user, the account key of a member of
// the project (as user_account_key holds it); the platform refuses any other
// account. A tool that needs a person's confirmation is refused in an SDK
// conversation: nobody sees a confirmation form there. Ordinary questions
// the agent asks back can be answered with SendPrompt.
//
// Limits per app and stage: 10 conversation starts a minute, 30 prompts a
// minute and 5 conversations with a turn running at once. Beyond them the
// platform refuses with URIAIRateLimited.
//
// Like the table operations it rides out a platform restart within the
// reconnect window (see WithReconnectWindow). Errors: ErrInvalidArgument
// when user is not positive, agent is blank, or opts cannot be converted;
// an *OperationError when the call fails or the platform refuses it, whose
// WampURI is e.g. URIAINotAMember, URIAIAgentNotFound, URIAIRateLimited or
// URIAIUnavailable. wamp.URINotAuthorized means that the app has no credential
// of its own: update the device agent to 0.20.14 or later and restart the app.
// When the procedure is not served at all, the message says that the
// platform's AI service is not available.
func (f *IronFlock) CreateConversation(ctx context.Context, user int, agent string, opts *ConversationOptions) (string, error) {
	if user <= 0 {
		return "", invalidf("user must be a project member's account key, got %d", user)
	}
	if strings.TrimSpace(agent) == "" {
		return "", invalidf("agent must name one of the app's agents; the IronFlock assistant cannot be chosen")
	}
	payload := map[string]any{"user": int64(user), "agent": agent}
	if opts != nil {
		for _, part := range []struct {
			name string
			m    map[string]any
		}{{"scope", opts.Scope}, {"context", opts.Context}} {
			if part.m == nil {
				continue
			}
			v, err := normalize(part.m)
			if err != nil {
				return "", invalidf("%s cannot be sent: %v", part.name, err)
			}
			payload[part.name] = v
		}
	}
	const op = "createConversation()"
	reply, err := f.aiCall(ctx, op, aiCreateProcedure, payload)
	if err != nil {
		return "", err
	}
	id := reply
	if m, ok := reply.(map[string]any); ok {
		id = m["conversation_id"]
	}
	if s, ok := id.(string); ok && s != "" {
		return s, nil
	}
	return "", &OperationError{Op: op,
		Err: fmt.Errorf("the platform answered without a conversation ID: %s", jsontext.Compact(reply))}
}

// SendPrompt sends a prompt to a conversation this app started with
// CreateConversation, in the same stage, and returns the platform's answer
// (see PromptReply). It calls sys.ai.conversation.send. A person's
// conversation in a board's chat widget is refused. At most 30 prompts a
// minute per app and stage; more are refused with URIAIRateLimited.
//
// By default it waits for the end of the agent's turn; opts.NoWait returns
// at once. A turn that failed or was cancelled is an answer with Success
// false, not an error. The SDK sets no time limit: when ctx ends, SendPrompt
// returns, but the agent's turn goes on; CancelConversation stops it.
//
// It rides out a platform restart within the reconnect window. Errors:
// ErrInvalidArgument when conversationID or text is blank; an
// *OperationError when the call fails or the platform refuses it, e.g. with
// URIAIConversationNotFound for a conversation this app did not start
// through the SDK, URIAIRateLimited, or wamp.URINotAuthorized (see
// CreateConversation).
func (f *IronFlock) SendPrompt(ctx context.Context, conversationID, text string, opts *PromptOptions) (*PromptReply, error) {
	if err := requireText("conversationID", conversationID); err != nil {
		return nil, err
	}
	if err := requireText("text", text); err != nil {
		return nil, err
	}
	wait := opts == nil || !opts.NoWait
	const op = "sendPrompt()"
	reply, err := f.aiCall(ctx, op, aiSendProcedure, map[string]any{
		"conversation_id": conversationID, "text": text, "wait": wait})
	if err != nil {
		return nil, err
	}
	m, ok := reply.(map[string]any)
	if !ok {
		return nil, &OperationError{Op: op,
			Err: fmt.Errorf("unexpected answer from the platform: %s", jsontext.Compact(reply))}
	}
	return promptReply(m), nil
}

// CancelConversation stops the agent's running turn in a conversation this
// app started with CreateConversation; a person's conversation in a board's
// chat widget is refused. It calls sys.ai.conversation.cancel. The
// conversation stays readable in the tables and takes further prompts.
//
// It rides out a platform restart within the reconnect window. Errors:
// ErrInvalidArgument when conversationID is blank; an *OperationError when
// the call fails or the platform refuses it, e.g. with
// URIAIConversationNotFound or wamp.URINotAuthorized (see CreateConversation).
func (f *IronFlock) CancelConversation(ctx context.Context, conversationID string) error {
	if err := requireText("conversationID", conversationID); err != nil {
		return err
	}
	_, err := f.aiCall(ctx, "cancelConversation()", aiCancelProcedure, map[string]any{"conversation_id": conversationID})
	return err
}

// aiCall calls a procedure of the platform's AI service with its one object
// argument, riding out a platform restart like the table operations, and
// returns the answer's first argument.
func (f *IronFlock) aiCall(ctx context.Context, op, procedure string, payload map[string]any) (any, error) {
	res, err := f.call(ctx, procedure, []any{payload}, nil, nil, f.reconnectWindow)
	if err != nil {
		// The router's own refusal has no arguments, one of the platform's
		// services always says why.
		var werr *wamp.Error
		if errors.As(err, &werr) && werr.URI == wamp.URINotAuthorized && len(werr.Args) == 0 {
			switch {
			case procedure == aiTranscribeProcedure:
				return nil, &OperationError{Op: op, Err: err, hint: noSpeechToText}
			case signedInWithSerial(f.conn):
				return nil, &OperationError{Op: op, Err: err, hint: noAppCredential(procedure)}
			}
		}
		return nil, historyFailed(op, procedure, err, aiConversationHint)
	}
	return res.Value(), nil
}

// signedInWithSerial reports whether the latest session of conn signed in with
// the device's serial number alone: a *wamp.Connection's (see package wampx),
// or what a test fake says.
func signedInWithSerial(conn wampConn) bool {
	if c, ok := conn.(interface{ signedInWithSerial() bool }); ok {
		return c.signedInWithSerial()
	}
	return wampx.SignedInWithSerial(conn)
}

// requireText fails with ErrInvalidArgument when value is blank.
func requireText(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return invalidf("%s must be a non-empty string, got %q", name, value)
	}
	return nil
}

// promptReply reads the answer of sys.ai.conversation.send.
func promptReply(m map[string]any) *PromptReply {
	text := func(key string) string {
		s, _ := m[key].(string)
		return s
	}
	out := &PromptReply{
		Success:        m["success"] == true,
		Response:       text("response"),
		ConversationID: text("conversation_id"),
		Error:          text("error"),
		Queued:         m["queued"] == true,
		Outcome:        text("outcome"),
		Raw:            m,
	}
	if tools, ok := m["tools_used"].([]any); ok {
		out.ToolsUsed = make([]string, 0, len(tools))
		for _, t := range tools {
			if s, ok := t.(string); ok {
				out.ToolsUsed = append(out.ToolsUsed, s)
			}
		}
	}
	if u, ok := m["usage"].(map[string]any); ok {
		model, _ := u["model"].(string)
		out.Usage = &PromptUsage{InputTokens: count(u["input_tokens"]), OutputTokens: count(u["output_tokens"]), Model: model}
	}
	return out
}

// count reads a non-negative whole number; 0 otherwise.
func count(v any) int64 {
	switch n := v.(type) {
	case int64:
		return max(n, 0)
	case uint64:
		return int64(min(n, uint64(math.MaxInt64)))
	case float64:
		if n >= 0 && n <= math.MaxInt64 {
			return int64(n)
		}
	}
	return 0
}

// CallContext names the AI conversation a call of a device function belongs
// to (see CallContextFrom).
type CallContext struct {
	// ConversationID is the conversation the person or the app started, also
	// when an agent it delegated to made the call. When it is a conversation
	// with this app's own agent, it matches conversation_id in the app's
	// ai-conversations and ai-messages tables. The IronFlock assistant and the
	// chat tile of another app can call the function too, and their
	// conversations are not in these tables. So do not require the row, and
	// use AccountID to know the person.
	ConversationID string
	// Agent is the calling agent's name as the app's ai-template.yml has it
	// (e.g. "case"); "" when the platform names none.
	Agent string
	// AccountID is the account key of the person of the conversation, the
	// same value as the authid of the rows this person saves and as
	// UserName.AccountID. In a conversation the app started with
	// CreateConversation it is the user the app named. It is "" when the
	// platform names none: check for that before you use it.
	AccountID string
}

// callContextKey is the context key of the *CallContext of an invocation.
type callContextKey struct{}

// CallContextFrom returns the AI conversation the running call of a device
// function belongs to: inside a handler registered with
// RegisterDeviceFunction (or its aliases) that an AI agent called as a tool,
// pass it the ctx the handler got.
//
// It returns nil for any other ctx, and inside a handler that no AI agent
// called (a board's action, another device, a direct call). It never panics.
// It needs a later IronFlock version than 1.7.57; on an older one it always
// returns nil. A newer one says nothing when it is not certain, so nil does
// not prove that no AI agent called. The handler's own arguments do not change.
//
// The platform sets the values, and no other caller can. The AI model writes
// the function's arguments: read the person from AccountID, never from an
// argument. The account says who it is. The app decides what they may do.
//
// Calls that run at the same time each see their own. Goroutines the handler
// starts with that ctx (or one derived from it) see the same context; each
// call returns a new value.
func CallContextFrom(ctx context.Context) *CallContext {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(callContextKey{}).(*CallContext)
	if c == nil {
		return nil
	}
	cc := *c
	return &cc
}

// withCallContext returns ctx carrying the call context of inv, taken from
// its detail x_ironflock_trace — or no call context, also when ctx carried
// one already.
func withCallContext(ctx context.Context, inv *Invocation) context.Context {
	var c *CallContext
	if inv != nil {
		c = callContextOf(inv.Details[traceDetail])
	}
	return context.WithValue(ctx, callContextKey{}, c)
}

// callContextOf reads a trace detail: nil unless it is an object with a
// non-empty conversation_id string. An agent or an account that is missing or
// no string is "", and other keys are ignored. The account is never made from
// another type: it decides what a person may see.
func callContextOf(trace any) *CallContext {
	m, ok := trace.(map[string]any)
	if !ok {
		return nil
	}
	id, _ := m["conversation_id"].(string)
	if id == "" {
		return nil
	}
	agent, _ := m["agent"].(string)
	account, _ := m["account_id"].(string)
	return &CallContext{ConversationID: id, Agent: agent, AccountID: account}
}
