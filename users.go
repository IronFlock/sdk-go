package ironflock

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/ironflock/sdk-go/wamp"
)

// uriUsersNames is the procedure on the app's own realm that answers the
// names of people.
const uriUsersNames = "sys.users.names"

// maxUserNamesPerCall is the most account IDs the platform takes in one call.
const maxUserNamesPerCall = 200

// UserName is the name of a person who can open the app (see GetUserNames).
type UserName struct {
	// AccountID is the ID the name was asked for: the person's account ID,
	// as the authid of the rows they save holds it.
	AccountID string `json:"account_id"`
	// Username is the person's IronFlock username. It is empty for the few
	// old accounts whose username is an e-mail address.
	Username string `json:"username"`
	// Firstname and Lastname are as the person entered them, and may be
	// empty.
	Firstname string `json:"firstname"`
	Lastname  string `json:"lastname"`
	// Pending is true while a person who was invited by e-mail has not
	// signed up. All three names are empty until then.
	Pending bool `json:"pending"`
}

// GetUserNames returns the names of people, for account IDs the app knows:
// the authid of a row a person saved is such an ID.
//
// The result has one entry for each ID whose account can open this app now.
// Every other ID has no entry, and that is not an error: an account that
// cannot open the app (any more), a deleted one, and a value that is no
// account ID at all, such as the authid of a row a device wrote. So the
// authid values of rows can be passed on as they are. The order of the
// entries means nothing (match them by AccountID), and an ID given twice has
// one entry.
//
// A name is for showing. It never decides who somebody is or what they may
// do: that is the account ID. The SDK keeps no names. Ask when the app meets
// an ID it does not know, keep the name in a table of the app's own, and ask
// again now and then, because names change and people lose access.
//
// The platform takes 200 IDs in a call; a longer list is sent in several
// calls, one after the other. It takes 120 calls a minute for an app in one
// project and stage, those of all its devices together. If one call fails,
// GetUserNames returns the error and no names. Without any ID it returns an
// empty list and asks nothing.
//
// It waits up to 10s for a connection and is not retried. Errors: an
// *OperationError when the call fails or the platform refuses it, whose
// WampURI is e.g. URIUsersRateLimited or URIUsersUnavailable; one that wraps
// ErrPlatformTooOld when the platform cannot look up names yet.
func (f *IronFlock) GetUserNames(ctx context.Context, accountIDs []string) ([]UserName, error) {
	// Each ID once over all calls, so that it has one entry.
	ids := make([]any, 0, len(accountIDs))
	seen := make(map[string]bool, len(accountIDs))
	for _, id := range accountIDs {
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	names := []UserName{}
	for chunk := range slices.Chunk(ids, maxUserNamesPerCall) {
		part, err := f.userNames(ctx, chunk)
		if err != nil {
			return nil, err
		}
		names = append(names, part...)
	}
	return names, nil
}

// userNames asks for the names of at most maxUserNamesPerCall account IDs.
func (f *IronFlock) userNames(ctx context.Context, ids []any) ([]UserName, error) {
	const op = "getUserNames()"
	res, err := f.call(ctx, uriUsersNames, []any{map[string]any{"account_ids": ids}}, nil, nil, 0)
	if err != nil {
		switch WampURI(err) {
		case wamp.URINoSuchProcedure, wamp.URINotAuthorized:
			// An empty list would say that these people cannot open the app.
			return nil, &OperationError{Op: op, Err: fmt.Errorf("%w: %w", ErrPlatformTooOld, err), hint: userNamesHint}
		}
		if wamp.IsNotServedYet(err) {
			// Refused as an invalid argument, but the IDs are not what is wrong.
			return nil, &OperationError{Op: op, Err: err, note: "the app's data backend is starting, try again later"}
		}
		return nil, operationFailed(op, err)
	}
	// An answer that cannot be read is an error too, for the same reason.
	answer, err := Decode[struct {
		Users []UserName `json:"users"`
	}](res.Value())
	if err == nil && answer.Users == nil {
		err = errors.New("no list of users")
	}
	if err == nil && slices.ContainsFunc(answer.Users, func(u UserName) bool { return u.AccountID == "" }) {
		err = errors.New("a user without an account ID")
	}
	if err != nil {
		return nil, &OperationError{Op: op, Err: fmt.Errorf("%w: %w", errUnexpectedResult, err)}
	}
	return answer.Users, nil
}
