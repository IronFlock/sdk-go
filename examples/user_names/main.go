// Shows who saved a row: looks up the names of the people behind the authid
// of an app's rows, and keeps them in a table of the app's own.
//
// Both tables are declared in the app's .ironflock/data-template.yml:
// "orders", which people fill in on a board, and "people" with the columns
// account_id, username, firstname and lastname. A board shows the names from
// "people".
package main

import (
	"context"
	"log"
	"time"

	ironflock "github.com/ironflock/sdk-go"
)

// askAgainAfter is how long a name is kept before the app asks again: names
// change, and people lose access.
const askAgainAfter = 24 * time.Hour

func main() {
	ifl, err := ironflock.New()
	if err != nil {
		log.Fatal(err)
	}
	err = ifl.Run(context.Background(), func(ctx context.Context) error {
		ids := make(chan string, 100)
		_, err := ifl.SubscribeToTable(ctx, "orders", func(ev *ironflock.Event) {
			// The account ID of the person who saved the row. A row a device
			// wrote has another authid: the lookup has no entry for it.
			if id, ok := ev.Row()["authid"].(string); ok {
				select {
				case ids <- id:
				case <-ctx.Done():
				}
			}
		})
		if err != nil {
			return err
		}

		asked := make(map[string]time.Time)
		for {
			select {
			case <-ctx.Done():
				return nil
			case id := <-ids:
				if time.Since(asked[id]) < askAgainAfter {
					continue
				}
				if err := saveName(ctx, ifl, id); err != nil {
					log.Print(err) // the next row of this person asks again
					continue
				}
				asked[id] = time.Now()
			}
		}
	})
	if err != nil {
		log.Fatal(err)
	}
}

// saveName looks up the name behind an account ID and stores it.
func saveName(ctx context.Context, ifl *ironflock.IronFlock, id string) error {
	names, err := ifl.GetUserNames(ctx, []string{id})
	if err != nil {
		// e.g. ErrPlatformTooOld, URIUsersRateLimited or URIUsersUnavailable
		return err
	}
	for _, n := range names {
		// A name is for showing. Who somebody is, and what they may do, is
		// decided by the account ID only.
		err := ifl.PublishToTable(ctx, "people", ironflock.Row{
			"tsp":        time.Now(),
			"account_id": n.AccountID,
			"username":   n.Username,
			"firstname":  n.Firstname,
			"lastname":   n.Lastname,
		})
		if err != nil {
			return err
		}
	}
	return nil
}
