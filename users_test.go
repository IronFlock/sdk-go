package ironflock

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/ironflock/sdk-go/wamp"
)

// namesCall is the call of sys.users.names for ids.
func namesCall(ids ...any) fakeCall {
	return fakeCall{Procedure: "sys.users.names", Args: []any{map[string]any{"account_ids": ids}}}
}

// userEntry is a person as sys.users.names answers them.
func userEntry(id string) map[string]any {
	return map[string]any{"account_id": id, "username": "user" + id, "firstname": "", "lastname": "", "pending": false}
}

// answerEveryName makes c answer sys.users.names with an entry for each ID.
func answerEveryName(c *fakeConn) {
	c.callFn = func(call fakeCall) (*wamp.Result, error) {
		users := []any{}
		for _, id := range call.Args[0].(map[string]any)["account_ids"].([]any) {
			users = append(users, userEntry(id.(string)))
		}
		return resultOf(map[string]any{"users": users}), nil
	}
}

// accountIDs are the IDs from 1 to n.
func accountIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprint(i + 1)
	}
	return ids
}

func TestGetUserNames(t *testing.T) {
	f := flock(t)
	answer(f.own, map[string]any{"users": []any{
		map[string]any{"account_id": "17", "username": "ada", "firstname": "Ada", "lastname": "Lovelace", "pending": false},
		map[string]any{"account_id": "18", "username": "", "firstname": "", "lastname": "", "pending": true},
	}})
	got, err := f.GetUserNames(bg, []string{"17", "18"})
	if err != nil {
		t.Fatal(err)
	}
	want := []UserName{
		{AccountID: "17", Username: "ada", Firstname: "Ada", Lastname: "Lovelace"},
		{AccountID: "18", Pending: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("names %#v\nwant %#v", got, want)
	}
	if calls := f.own.allCalls(); !reflect.DeepEqual(calls, []fakeCall{namesCall("17", "18")}) {
		t.Errorf("calls %#v", calls)
	}
}

// The authid of a device's row is no account ID: it is sent as it is, and an
// ID without an entry is not an error.
func TestGetUserNamesLeavesOutWhoCannotOpenTheApp(t *testing.T) {
	f := flock(t)
	ids := []string{"anonymous", "06a0bf96-a539-4d6a-8471-ac7adc67616e", "", "99999"}
	answer(f.own, map[string]any{"users": []any{}})
	got, err := f.GetUserNames(bg, ids)
	if err != nil || got == nil || len(got) != 0 {
		t.Errorf("got %#v, %v; want an empty list", got, err)
	}
	want := namesCall("anonymous", "06a0bf96-a539-4d6a-8471-ac7adc67616e", "", "99999")
	if call := f.own.lastCall(t); !reflect.DeepEqual(call, want) {
		t.Errorf("call %#v\nwant %#v", call, want)
	}
}

func TestGetUserNamesWithoutIDsAsksNothing(t *testing.T) {
	f := flock(t)
	for _, ids := range [][]string{nil, {}} {
		got, err := f.GetUserNames(bg, ids)
		if err != nil || got == nil || len(got) != 0 {
			t.Errorf("got %#v, %v; want an empty list", got, err)
		}
	}
	if n := len(f.own.allCalls()); n != 0 {
		t.Errorf("%d calls, want none", n)
	}
}

func TestGetUserNamesSplitsALongList(t *testing.T) {
	for _, tc := range []struct {
		ids  int
		want []int
	}{
		{1, []int{1}}, {200, []int{200}}, {201, []int{200, 1}}, {450, []int{200, 200, 50}},
	} {
		f := flock(t)
		answerEveryName(f.own)
		ids := accountIDs(tc.ids)
		got, err := f.GetUserNames(bg, ids)
		if err != nil {
			t.Fatal(err)
		}
		var sizes []int
		for _, call := range f.own.allCalls() {
			sizes = append(sizes, len(call.Args[0].(map[string]any)["account_ids"].([]any)))
		}
		if !reflect.DeepEqual(sizes, tc.want) {
			t.Errorf("%d IDs: calls of %v, want %v", tc.ids, sizes, tc.want)
		}
		var answered []string
		for _, n := range got {
			answered = append(answered, n.AccountID)
		}
		if !reflect.DeepEqual(answered, ids) {
			t.Errorf("%d IDs: %d entries, or not those asked for", tc.ids, len(answered))
		}
	}
}

// An ID given twice has one entry, also when the two would be in different
// calls.
func TestGetUserNamesAsksForEachIDOnce(t *testing.T) {
	f := flock(t)
	answerEveryName(f.own)
	ids := accountIDs(200)
	got, err := f.GetUserNames(bg, append(ids, "1", "7"))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(f.own.allCalls()); n != 1 || len(got) != 200 {
		t.Errorf("%d calls and %d entries, want 1 and 200", n, len(got))
	}
}

func TestGetUserNamesErrors(t *testing.T) {
	for _, tc := range []struct{ uri, text string }{
		{"wamp.error.invalid_argument", "at most 200 account ids per call, got 201"},
		{"sys.users.error.rate_limited", "too many calls"},
		{"sys.users.error.unavailable", "the names cannot be read now, try again later"},
		{"wamp.error.authorization_failed", "try again"},
	} {
		f := flock(t)
		fail(f.own, wampErr(tc.uri, tc.text))
		got, err := f.GetUserNames(bg, []string{"17"})
		var oerr *OperationError
		if got != nil || !errors.As(err, &oerr) || WampURI(err) != tc.uri || errors.Is(err, ErrPlatformTooOld) {
			t.Errorf("%s: %#v, %v", tc.uri, got, err)
			continue
		}
		if want := "getUserNames() failed with WAMP error '" + tc.uri + `' — ["` + tc.text + `"]`; err.Error() != want {
			t.Errorf("message %q\nwant %q", err, want)
		}
		if n := len(f.own.allCalls()); n != 1 {
			t.Errorf("%s: %d calls, want no retry", tc.uri, n)
		}
	}
	if URIUsersRateLimited != "sys.users.error.rate_limited" || URIUsersUnavailable != "sys.users.error.unavailable" {
		t.Error("the URI constants do not name the platform's errors")
	}
}

// While the data backend starts, its client refuses the call as an invalid
// argument: the message says that the IDs are not what is wrong.
func TestGetUserNamesWhileTheDataBackendStarts(t *testing.T) {
	f := flock(t)
	fail(f.own, wampErr("wamp.error.invalid_argument", "client has no handler for registration 7"))
	got, err := f.GetUserNames(bg, []string{"17"})
	if got != nil || err == nil || errors.Is(err, ErrPlatformTooOld) {
		t.Fatalf("got %#v, %v", got, err)
	}
	mustContain(t, err.Error(), "wamp.error.invalid_argument", "data backend is starting, try again later")
}

// When a later call of a long list fails, the names read so far are not
// returned: a missing entry would say that a person cannot open the app.
func TestGetUserNamesReturnsNoPartOfAList(t *testing.T) {
	f := flock(t)
	calls := 0
	f.own.callFn = func(fakeCall) (*wamp.Result, error) {
		if calls++; calls == 2 {
			return nil, wampErr(URIUsersRateLimited, "too many calls")
		}
		return resultOf(map[string]any{"users": []any{userEntry("1")}}), nil
	}
	got, err := f.GetUserNames(bg, accountIDs(500))
	if got != nil || WampURI(err) != URIUsersRateLimited || calls != 2 {
		t.Errorf("got %#v, %v after %d calls", got, err, calls)
	}
}

// Both refusals mean the same: the platform does not have the lookup. The
// next call asks again.
func TestGetUserNamesOnAnOlderPlatform(t *testing.T) {
	for _, uri := range []string{"wamp.error.no_such_procedure", "wamp.error.not_authorized"} {
		f := flock(t)
		fail(f.own, wampErr(uri))
		got, err := f.GetUserNames(bg, []string{"17"})
		if got != nil || !errors.Is(err, ErrPlatformTooOld) || WampURI(err) != uri {
			t.Errorf("%s: %#v, %v", uri, got, err)
			continue
		}
		if want := "getUserNames() failed: IronFlock cannot look up the names of people for this app. Update the platform, or the device agent if the app has no credential of its own (APP_AUTH_ID)."; err.Error() != want {
			t.Errorf("message %q\nwant %q", err, want)
		}

		answerEveryName(f.own)
		if got, err := f.GetUserNames(bg, []string{"17"}); err != nil || len(got) != 1 {
			t.Errorf("after the update: %#v, %v", got, err)
		}
	}
}

// An answer that cannot be read never becomes an empty list.
func TestGetUserNamesUnexpectedAnswer(t *testing.T) {
	f := flock(t)
	for _, reply := range []any{
		nil, "names", []any{}, map[string]any{}, map[string]any{"users": nil}, map[string]any{"users": "ada"},
		map[string]any{"users": []any{"ada"}}, map[string]any{"users": []any{nil}},
		map[string]any{"users": []any{map[string]any{"username": "ada"}}},
	} {
		answer(f.own, reply)
		got, err := f.GetUserNames(bg, []string{"17"})
		var oerr *OperationError
		if got != nil || !errors.As(err, &oerr) || !errors.Is(err, errUnexpectedResult) || !strings.HasPrefix(err.Error(), "getUserNames() failed: ") {
			t.Errorf("answer %#v: %#v, %v", reply, got, err)
		}
	}
}
