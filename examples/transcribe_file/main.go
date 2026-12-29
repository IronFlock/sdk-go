// Stores a recording in the app's file storage and prints what is said in
// it.
//
//	go run . -language de shift.m4a
//
// Every transcription is paid with the AI credits of the project's owner.
package main

import (
	"context"
	"flag"
	"log"
	"path/filepath"

	ironflock "github.com/ironflock/sdk-go"
)

func main() {
	language := flag.String("language", "", "language that is spoken, e.g. en or de-CH; found by the platform when empty")
	flag.Parse()
	if flag.NArg() != 1 {
		log.Fatal("usage: transcribe_file [-language code] <audio file>")
	}

	ifl, err := ironflock.New()
	if err != nil {
		log.Fatal(err)
	}
	err = ifl.Run(context.Background(), func(ctx context.Context) error {
		key := "recordings/" + filepath.Base(flag.Arg(0))
		if _, err := ifl.Files().PutFile(ctx, key, flag.Arg(0)); err != nil {
			return err
		}

		// It can take minutes. Do not call it again in a loop when it fails:
		// after a timeout or a lost connection the transcription may still be
		// made and paid.
		result, err := ifl.TranscribeFile(ctx, key, &ironflock.TranscribeOptions{Language: *language, Speakers: true})
		switch ironflock.WampURI(err) {
		case ironflock.URIAINotAudio, ironflock.URIAIFileTooLarge, ironflock.URIAIAudioTooLong:
			log.Printf("this file cannot be transcribed: %v", err)
			return nil
		case ironflock.URIAIRateLimited, ironflock.URIAIUnavailable:
			log.Printf("not now, try again later: %v", err)
			return nil
		}
		if err != nil {
			return err
		}

		log.Printf("%.0f seconds, language %q", result.Duration, result.Language)
		for _, s := range result.Segments {
			speaker := 0
			if s.Speaker != nil {
				speaker = *s.Speaker
			}
			log.Printf("%7.2f speaker %d: %s", s.Start, speaker, s.Text)
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
