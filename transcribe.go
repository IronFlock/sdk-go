package ironflock

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"time"

	"github.com/ironflock/sdk-go/filestore"
	"github.com/ironflock/sdk-go/internal/wampx"
)

// aiTranscribeProcedure is the platform's speech to text for a file of the
// app's own storage.
const aiTranscribeProcedure = "sys.ai.transcribe"

// transcribeTimeout is how long TranscribeFile waits for the answer, once
// the call is sent. An hour of speech takes a few minutes. Only tests change
// it.
var transcribeTimeout = 300 * time.Second

// noSpeechToText is why the platform refuses the name itself, with a
// wamp.error.not_authorized without a reason: its router does not know the
// name, or the app signed in without a credential of its own, as it does under
// an old device agent. The other SDKs use the same text.
const noSpeechToText = "the platform refuses the procedure '" + aiTranscribeProcedure + "' to this app. " +
	"An IronFlock version without speech to text does that. Update the platform, or the device agent " +
	"(0.20.14 or later) if the app has no credential of its own (APP_AUTH_ID)."

// TranscribeOptions configure TranscribeFile.
type TranscribeOptions struct {
	// Namespace is the namespace of the file, as in the file calls
	// (filestore.Namespace); "" is filestore.DefaultNamespace.
	Namespace string
	// Language is the language that is spoken, as a code such as "en", "de"
	// or "de-CH"; "" lets the platform detect it.
	Language string
	// Speakers tells the speakers apart (TranscriptionSegment.Speaker).
	Speakers bool
}

// TranscriptionSegment is a stretch of speech between two pauses.
type TranscriptionSegment struct {
	// Start and End are seconds from the beginning of the recording.
	Start, End float64
	// Speaker is who speaks: a whole number from 0, or nil unless
	// TranscribeOptions.Speakers asked for it. The same number is the same
	// person within this file only.
	Speaker *int
	Text    string
}

// Transcription is the text of an audio file (see TranscribeFile).
//
// The fields are read defensively: a text only from a string, a number only
// from a number. Raw is the answer as the platform sent it.
type Transcription struct {
	// Text is the whole text; "" when nobody speaks.
	Text string
	// Language is the language of the text; "" when the platform found none,
	// as in a recording without speech.
	Language string
	// Duration is the length of the recording in seconds.
	Duration float64
	// Segments are the stretches of speech, in order.
	Segments []TranscriptionSegment
	// Raw is the platform's answer as sent.
	Raw map[string]any
}

// TranscribeFile turns the speech in an audio file into text. The file is one
// of the app's own storage (Files), named by its key: the platform reads it
// there, so the app does not send it. It calls sys.ai.transcribe on the app's
// realm. It returns when the text is there, which can take minutes, and waits
// at most 300 s for the answer; ctx can end the wait earlier.
//
// Every transcription is paid, by the project's owner: 0.33 AI credits for
// each started minute of the recording, rounded up to whole credits once per
// file. A call the platform refuses costs nothing. So the SDK never sends a
// call again that may have run, and the app should not do it blindly either:
// after a timeout or a lost connection the transcription may still be made
// and paid.
//
// Formats: MP3, MP2, M4A, MP4, AAC (ADTS), WAV, FLAC, Ogg (Opus, Vorbis) and
// WebM, recognised by the content and not by the name. Raw PCM is none of
// them. Limits: 60 MiB and 60 minutes for a file; 10 calls a minute, 3 at the
// same time and 600 minutes of recordings in any 60 minutes for the app in one
// project and stage; 4 calls at the same time for all apps in the projects of
// one owner. An appliance: 3 at the same time, 20 calls a minute and 1,200
// minutes in any 60 minutes.
//
// It needs a later IronFlock version than 1.7.57, and a device agent of
// version 0.20.14 or later, which gives the app its own credential.
//
// On an appliance it works when the appliance is connected to the IronFlock
// cloud: the recording goes over that connection to the cloud and on to the
// speech service. Without the connection it fails with URIAIUnavailable.
//
// A call that reached no handler, because the platform restarts, is retried
// within the reconnect window. Errors: ErrInvalidArgument when path is blank;
// an *OperationError when the call fails or the platform refuses it. It wraps
// context.DeadlineExceeded when there was no answer in time. The WampURI of a
// refusal is wamp.error.invalid_argument, wamp.error.not_authorized,
// URIAIFileNotFound, URIAINotAudio, URIAIFileTooLarge, URIAIAudioTooLong,
// URIAIRateLimited, URIAINoCredits or URIAIUnavailable, and its first argument
// says what is wrong. wamp.error.not_authorized means that the app may not
// read this file, that the IronFlock version has no speech to text yet, or
// that the app has no credential of its own because the device agent is older
// than 0.20.14.
// wamp.error.canceled is no refusal: the platform's AI service went away
// during the call, and as after a timeout the text may or may not have been
// made and paid for.
func (f *IronFlock) TranscribeFile(ctx context.Context, path string, opts *TranscribeOptions) (*Transcription, error) {
	if err := requireText("path", path); err != nil {
		return nil, err
	}
	if opts == nil {
		opts = &TranscribeOptions{}
	}
	payload := map[string]any{
		"path":      path,
		"namespace": cmp.Or(opts.Namespace, filestore.DefaultNamespace),
		"language":  nil,
		"speakers":  opts.Speakers,
	}
	if opts.Language != "" {
		payload["language"] = opts.Language
	}
	const op = "transcribeFile()"
	reply, err := f.aiCall(wampx.WithAnswerLimit(ctx, transcribeTimeout), op, aiTranscribeProcedure, payload)
	if err != nil {
		return nil, err
	}
	m, ok := reply.(map[string]any)
	if !ok {
		// Only its type: the answer can hold what was said in the recording.
		return nil, &OperationError{Op: op,
			Err: fmt.Errorf("unexpected answer from the platform: %T instead of an object", reply)}
	}
	return transcription(m), nil
}

// transcription reads the answer of sys.ai.transcribe.
func transcription(m map[string]any) *Transcription {
	out := &Transcription{Raw: m}
	out.Text, _ = m["text"].(string)
	out.Language, _ = m["language"].(string)
	out.Duration, _ = number(m["duration"])
	segments, _ := m["segments"].([]any)
	out.Segments = make([]TranscriptionSegment, 0, len(segments))
	for _, s := range segments {
		segment, ok := s.(map[string]any)
		if !ok {
			continue
		}
		part := TranscriptionSegment{Speaker: speaker(segment["speaker"])}
		part.Start, _ = number(segment["start"])
		part.End, _ = number(segment["end"])
		part.Text, _ = segment["text"].(string)
		out.Segments = append(out.Segments, part)
	}
	return out
}

// number reads a number, which arrives as an integer when it is a whole one;
// 0 and false for anything else.
func number(v any) (float64, bool) {
	switch n := v.(type) {
	case int64:
		return float64(n), true
	case uint64:
		return float64(n), true
	case float64:
		return n, true
	}
	return 0, false
}

// speaker reads the number of a speaker; nil unless v is a whole number from
// 0.
func speaker(v any) *int {
	n, ok := number(v)
	if !ok || n < 0 || n > math.MaxInt32 || n != math.Trunc(n) {
		return nil
	}
	i := int(n)
	return &i
}
