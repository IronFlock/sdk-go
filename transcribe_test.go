package ironflock

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ironflock/nexus/v3/client"
	nxwamp "github.com/ironflock/nexus/v3/wamp"
	"github.com/ironflock/sdk-go/internal/jsontext"
	"github.com/ironflock/sdk-go/wamp"
)

// Speech to text for a file of the app's own storage: TranscribeFile. It
// calls sys.ai.transcribe on the app's own realm with one object argument.
// Every success is paid, so the most important thing here is that a call that
// may have run is never sent a second time: the tests of that run against an
// in-process WAMP router and count the calls that reach the callee.
//
// The four SDKs have the same cases (transcribeWire, transcribeAnswers,
// transcribeRefusals) in the same order.

const transcribedFile = "recordings/shift.m4a"

// transcribeWire is the options of a call and the object on the wire. Always
// all four keys.
var transcribeWire = []struct {
	name string
	opts *TranscribeOptions
	want map[string]any
}{
	{"the path alone", nil,
		map[string]any{"path": transcribedFile, "namespace": "default", "language": nil, "speakers": false}},
	{"every option", &TranscribeOptions{Namespace: "audio", Language: "de-CH", Speakers: true},
		map[string]any{"path": transcribedFile, "namespace": "audio", "language": "de-CH", "speakers": true}},
	// An option that is not set is "" in Go.
	{"the empty namespace, which is the default one", &TranscribeOptions{Namespace: ""},
		map[string]any{"path": transcribedFile, "namespace": "default", "language": nil, "speakers": false}},
}

func speakerNumber(n int) *int { return &n }

// transcribeAnswers is what the platform answers. A whole number of seconds
// arrives as an integer.
var transcribeAnswers = []struct {
	name string
	raw  map[string]any
	want Transcription
}{
	{"without speakers",
		map[string]any{"text": "Guten Morgen. Die Pumpe ist undicht.", "language": "de", "duration": int64(62), "segments": []any{
			map[string]any{"start": 0.08, "end": 1.2, "text": "Guten Morgen."},
			map[string]any{"start": int64(2), "end": 4.515, "text": "Die Pumpe ist undicht."},
		}},
		Transcription{Text: "Guten Morgen. Die Pumpe ist undicht.", Language: "de", Duration: 62, Segments: []TranscriptionSegment{
			{Start: 0.08, End: 1.2, Text: "Guten Morgen."},
			{Start: 2, End: 4.515, Text: "Die Pumpe ist undicht."},
		}}},
	{"with speakers",
		map[string]any{"text": "Guten Morgen. Morgen.", "language": "de", "duration": 3.25, "segments": []any{
			map[string]any{"start": 0.08, "end": 1.2, "speaker": int64(0), "text": "Guten Morgen."},
			map[string]any{"start": 1.9, "end": 2.4, "speaker": int64(1), "text": "Morgen."},
		}},
		Transcription{Text: "Guten Morgen. Morgen.", Language: "de", Duration: 3.25, Segments: []TranscriptionSegment{
			{Start: 0.08, End: 1.2, Speaker: speakerNumber(0), Text: "Guten Morgen."},
			{Start: 1.9, End: 2.4, Speaker: speakerNumber(1), Text: "Morgen."},
		}}},
	{"silence",
		map[string]any{"text": "", "language": nil, "duration": 12.5, "segments": []any{}},
		Transcription{Duration: 12.5, Segments: []TranscriptionSegment{}}},
}

// transcribeRefusals is every refusal of the platform, with its sentence.
var transcribeRefusals = []struct{ uri, sentence string }{
	{"wamp.error.invalid_argument", "The speech service does not know this language."},
	{"wamp.error.not_authorized", "The app may not read this file."},
	{"wamp.error.authorization_failed", "authorization temporarily unavailable"},
	{URIAIFileNotFound, `There is no file "recordings/shift.m4a" in the namespace "default".`},
	{URIAINotAudio, "This is not an audio file that can be transcribed."},
	{URIAIFileTooLarge, "The file has 75 MiB. A file to transcribe has at most 60 MiB."},
	{URIAIAudioTooLong, "The recording is 75 minutes long. A recording to transcribe is at most 60 minutes long."},
	{URIAIRateLimited, "An app can have at most 10 files transcribed a minute."},
	{URIAINoCredits, "The project has no AI credits left, so the file was not transcribed."},
	{URIAIUnavailable, "The speech service is not available right now. Please try again later."},
}

func TestTranscribeErrorURIsAreThePlatforms(t *testing.T) {
	for got, want := range map[string]string{
		URIAIFileNotFound: "ironflock.ai.file_not_found",
		URIAINotAudio:     "ironflock.ai.not_audio",
		URIAIFileTooLarge: "ironflock.ai.file_too_large",
		URIAIAudioTooLong: "ironflock.ai.audio_too_long",
		URIAIRateLimited:  "ironflock.ai.rate_limited",
		URIAINoCredits:    "ironflock.ai.no_credits",
		URIAIUnavailable:  "ironflock.ai.unavailable",
	} {
		if got != want {
			t.Errorf("constant %q, want %q", got, want)
		}
	}
}

func TestTranscribeFileArgumentsOnTheWire(t *testing.T) {
	f := flock(t, WithReconnectWindow(7*time.Second))
	answer(f.own, transcribeAnswers[0].raw)
	for _, c := range transcribeWire {
		if _, err := f.TranscribeFile(bg, transcribedFile, c.opts); err != nil {
			t.Fatal(err)
		}
		want := fakeCall{
			Procedure: "sys.ai.transcribe",
			Args:      []any{c.want},
			Window:    7 * time.Second,
			Limit:     300 * time.Second,
		}
		if got := f.own.lastCall(t); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: call %#v\nwant %#v", c.name, got, want)
		}
	}
	// The limit is this call's alone.
	answer(f.own, map[string]any{"queued": true})
	if _, err := f.SendPrompt(bg, "conv-1", "hi", nil); err != nil {
		t.Fatal(err)
	}
	if limit := f.own.lastCall(t).Limit; limit != 0 {
		t.Errorf("SendPrompt has the limit %v", limit)
	}
}

func TestTranscribeFileReturnsTheAnswer(t *testing.T) {
	f := flock(t)
	for _, c := range transcribeAnswers {
		answer(f.own, c.raw)
		got, err := f.TranscribeFile(bg, transcribedFile, &TranscribeOptions{Speakers: c.name == "with speakers"})
		if err != nil {
			t.Fatal(err)
		}
		c.want.Raw = c.raw
		if !reflect.DeepEqual(got, &c.want) {
			t.Errorf("%s: %#v\nwant %#v", c.name, got, &c.want)
		}
	}
}

// The recording is paid for: an answer that is odd in one place is still an
// answer.
func TestTranscriptionIsReadDefensively(t *testing.T) {
	raw := map[string]any{"text": int64(5), "language": true, "duration": "62", "segments": []any{
		"no object",
		map[string]any{"start": uint64(1), "end": "2", "speaker": 2.0, "text": "a"},
		map[string]any{"speaker": int64(-1)},
		map[string]any{"speaker": 0.5},
		map[string]any{"speaker": true},
		map[string]any{"speaker": nil},
	}}
	want := &Transcription{Raw: raw, Segments: []TranscriptionSegment{
		{Start: 1, Speaker: speakerNumber(2), Text: "a"}, {}, {}, {}, {}}}
	if got := transcription(raw); !reflect.DeepEqual(got, want) {
		t.Errorf("%#v\nwant %#v", got, want)
	}
	if got := transcription(map[string]any{"segments": "x"}); got.Segments == nil || len(got.Segments) != 0 {
		t.Errorf("segments %#v", got.Segments)
	}
}

// The error names only the type of the answer, which can hold what was said:
// that belongs in no log.
func TestTranscribeFileRefusesAnAnswerThatIsNoObject(t *testing.T) {
	f := flock(t)
	for _, c := range []struct {
		raw  any
		kind string
	}{
		{"Guten Morgen.", "string"},
		{nil, "<nil>"},
		{[]any{transcribeAnswers[0].raw}, "[]interface {}"},
		{int64(5), "int64"},
	} {
		answer(f.own, c.raw)
		got, err := f.TranscribeFile(bg, transcribedFile, nil)
		var oerr *OperationError
		want := "transcribeFile() failed: unexpected answer from the platform: " + c.kind + " instead of an object"
		if got != nil || !errors.As(err, &oerr) || err.Error() != want {
			t.Errorf("answer %#v: %v, %v\nwant %q", c.raw, got, err, want)
		}
	}
}

func TestTranscribeFileRequiresAPath(t *testing.T) {
	f := flock(t)
	answer(f.own, transcribeAnswers[0].raw)
	for _, path := range []string{"", "  "} {
		got, err := f.TranscribeFile(bg, path, nil)
		if got != nil || !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "path must be a non-empty string") {
			t.Errorf("path %q: %v, %v", path, got, err)
		}
	}
	if n := len(f.own.allCalls()); n != 0 {
		t.Errorf("%d invalid calls reached the connection", n)
	}
}

func TestTranscribeFileRefusals(t *testing.T) {
	f := flock(t)
	for _, c := range transcribeRefusals {
		fail(f.own, wampErr(c.uri, c.sentence))
		got, err := f.TranscribeFile(bg, transcribedFile, nil)
		var oerr *OperationError
		var werr *WampError
		if got != nil || WampURI(err) != c.uri || !errors.As(err, &oerr) || !errors.As(err, &werr) {
			t.Fatalf("%s: %v, %v", c.uri, got, err)
		}
		if !reflect.DeepEqual(werr.Args, []any{c.sentence}) {
			t.Errorf("%s: args %#v", c.uri, werr.Args)
		}
		want := "transcribeFile() failed with WAMP error '" + c.uri + "' — " + jsontext.Compact([]any{c.sentence})
		if err.Error() != want {
			t.Errorf("message %q\nwant %q", err, want)
		}
	}
}

func TestTranscribeFileOnAPlatformWithoutItNamesTheCause(t *testing.T) {
	f := flock(t)
	for _, c := range []struct{ uri, want string }{
		{wamp.URINoSuchProcedure, "transcribeFile() failed: procedure 'sys.ai.transcribe' is not registered. " +
			"The platform's AI service is not available."},
		// A router from before speech to text does not know the name. A
		// current one refuses it to an app that signed in without a
		// credential of its own. Both say only that the app is not
		// authorized.
		{wamp.URINotAuthorized, "transcribeFile() failed: the platform refuses the procedure 'sys.ai.transcribe' to this app. " +
			"An IronFlock version without speech to text does that. Update the platform, or the device agent " +
			"(0.20.14 or later) if the app has no credential of its own (APP_AUTH_ID)."},
	} {
		fail(f.own, wampErr(c.uri))
		_, err := f.TranscribeFile(bg, transcribedFile, nil)
		if err == nil || err.Error() != c.want || WampURI(err) != c.uri {
			t.Errorf("error %v\nwant %q", err, c.want)
		}
	}
}

// transcriber registers sys.ai.transcribe on a local client of tr. It counts
// the calls that reach it; answer gives the answer to each, by its number
// from 1.
func transcriber(t *testing.T, tr *testRouter, answer func(ctx context.Context, n int32) client.InvokeResult) (*client.Client, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	callee := tr.local(t)
	if err := callee.Register("sys.ai.transcribe", func(ctx context.Context, _ *nxwamp.Invocation) client.InvokeResult {
		return answer(ctx, calls.Add(1))
	}, nil); err != nil {
		t.Fatalf("local register: %v", err)
	}
	return callee, &calls
}

func transcribed() client.InvokeResult {
	return client.InvokeResult{Args: nxwamp.List{transcribeAnswers[0].raw}}
}

// never answers a call: it waits until the call is cancelled or its callee
// leaves.
func never(ctx context.Context, _ int32) client.InvokeResult {
	<-ctx.Done()
	return client.InvokeResult{Err: nxwamp.ErrCanceled}
}

// stillCalledOnce checks that no second call comes, also after the first
// pause between retries, which is 0.5 s.
func stillCalledOnce(t *testing.T, calls *atomic.Int32) {
	t.Helper()
	time.Sleep(wamp.RetryFirstDelay + 300*time.Millisecond)
	if n := calls.Load(); n != 1 {
		t.Errorf("sys.ai.transcribe was called %d times, want once", n)
	}
}

func TestATranscriptionWithoutAnAnswerInTimeIsNotSentAgain(t *testing.T) {
	limit := transcribeTimeout
	t.Cleanup(func() { transcribeTimeout = limit })
	transcribeTimeout = 50 * time.Millisecond

	tr := newTestRouter(t, true)
	f := startedRealFlock(t, tr)
	_, calls := transcriber(t, tr, never)
	_, err := f.TranscribeFile(timeout(t, 10*time.Second), transcribedFile, nil)
	const want = "transcribeFile() failed: no answer within 0.05 s. The call was sent, so it may still run"
	if err == nil || err.Error() != want || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error %v\nwant %q", err, want)
	}
	stillCalledOnce(t, calls)
	if !f.IsConnected() {
		t.Error("the connection is gone")
	}
}

func TestATranscriptionWhoseConnectionIsLostIsNotSentAgain(t *testing.T) {
	tr := newTestRouter(t, true)
	f := startedRealFlock(t, tr)
	_, calls := transcriber(t, tr, func(ctx context.Context, n int32) client.InvokeResult {
		if n == 1 {
			return never(ctx, n)
		}
		return transcribed()
	})
	failed := make(chan error, 1)
	go func() {
		_, err := f.TranscribeFile(bg, transcribedFile, nil)
		failed <- err
	}()
	eventually(t, "the call", func() bool { return calls.Load() == 1 })
	tr.ln.drop(false)
	if err := recv(t, failed, "the error of the call"); !errors.Is(err, wamp.ErrNotConnected) {
		t.Errorf("error %v", err)
	}
	eventuallyWithin(t, 10*time.Second, "the reconnect", f.IsConnected)
	stillCalledOnce(t, calls)
	// The connection is back, and a new call is one the app makes itself.
	if _, err := f.TranscribeFile(timeout(t, 10*time.Second), transcribedFile, nil); err != nil {
		t.Errorf("after the reconnect: %v", err)
	}
	if n := calls.Load(); n != 2 {
		t.Errorf("%d calls, want 2", n)
	}
}

func TestATranscriptionWhoseCalleeIsGoneIsNotSentAgain(t *testing.T) {
	tr := newTestRouter(t, true)
	f := startedRealFlock(t, tr)
	_, calls := transcriber(t, tr, func(context.Context, int32) client.InvokeResult {
		return client.InvokeResult{Err: nxwamp.ErrCanceled, Args: nxwamp.List{"callee gone"}}
	})
	if _, err := f.TranscribeFile(timeout(t, 10*time.Second), transcribedFile, nil); WampURI(err) != string(nxwamp.ErrCanceled) {
		t.Errorf("error %v", err)
	}
	stillCalledOnce(t, calls)
}

func TestATranscriptionTheAppStopsWaitingForIsNotSentAgain(t *testing.T) {
	tr := newTestRouter(t, true)
	f := startedRealFlock(t, tr)
	_, calls := transcriber(t, tr, never)
	ctx, cancel := context.WithCancel(bg)
	failed := make(chan error, 1)
	go func() {
		_, err := f.TranscribeFile(ctx, transcribedFile, nil)
		failed <- err
	}()
	eventually(t, "the call", func() bool { return calls.Load() == 1 })
	cancel()
	if err := recv(t, failed, "the error of the call"); !errors.Is(err, context.Canceled) {
		t.Errorf("error %v", err)
	}
	stillCalledOnce(t, calls)
}

// The platform restarts: first nobody serves the procedure, then its server
// has no handler for it yet. Neither call ran, so both are repeated.
func TestATranscriptionThatReachedNoHandlerIsSentUntilOneTakesIt(t *testing.T) {
	tr := newTestRouter(t, true)
	f := startedRealFlock(t, tr)
	calls := backendComingBack(t, tr, "sys.ai.transcribe")
	if _, err := f.TranscribeFile(timeout(t, 20*time.Second), transcribedFile, nil); err != nil {
		t.Fatalf("across a restart: %v", err)
	}
	if n := calls.Load(); n != 3 {
		t.Errorf("%d calls, want 3", n)
	}
}

func TestATranscriptionMadeWhileTheConnectionIsDownIsSentOnce(t *testing.T) {
	tr := newTestRouter(t, true)
	f := startedRealFlock(t, tr)
	_, calls := transcriber(t, tr, func(context.Context, int32) client.InvokeResult { return transcribed() })
	tr.ln.drop(true)
	eventually(t, "the lost connection", func() bool { return !f.IsConnected() })
	failed := make(chan error, 1)
	go func() {
		_, err := f.TranscribeFile(bg, transcribedFile, nil)
		failed <- err
	}()
	time.Sleep(100 * time.Millisecond)
	if n := calls.Load(); n != 0 {
		t.Errorf("%d calls without a connection", n)
	}
	tr.ln.resume()
	if err := recvWithin(t, failed, 15*time.Second, "the end of the call"); err != nil {
		t.Errorf("error %v", err)
	}
	stillCalledOnce(t, calls)
}

// In a tool call it works the same, and nothing of the tool call's context is
// in the message.
func TestTranscribeFileInAToolCall(t *testing.T) {
	f := flock(t)
	answer(f.own, transcribeAnswers[0].raw)
	invoke := registeredHandler(t, f, func(ctx context.Context, inv *Invocation) (any, error) {
		if CallContextFrom(ctx) == nil {
			t.Error("no call context in the tool call")
		}
		path, _ := inv.Args[0].(string)
		result, err := f.TranscribeFile(ctx, path, nil)
		if err != nil {
			return nil, err
		}
		return result.Text, nil
	})
	value, err := invoke(bg, &Invocation{Args: []any{transcribedFile}, Details: map[string]any{"x_ironflock_trace": testTrace}})
	if err != nil || value != transcribeAnswers[0].want.Text {
		t.Fatalf("invoke: %#v, %v", value, err)
	}
	inside := f.own.lastCall(t)
	if _, err := f.TranscribeFile(bg, transcribedFile, nil); err != nil {
		t.Fatal(err)
	}
	if outside := f.own.lastCall(t); !reflect.DeepEqual(inside, outside) || !reflect.DeepEqual(inside.Args, []any{transcribeWire[0].want}) {
		t.Errorf("inside %#v\noutside %#v", inside, outside)
	}
}
