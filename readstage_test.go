package ironflock

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/ironflock/sdk-go/wamp"
)

// alarmsResolveResult is what sys.appaccess.resolve answers for the alarms
// provider: PROD only, read on PROD.
func alarmsResolveResult() map[string]any {
	return map[string]any{
		"app":              "alarms",
		"provider_app_key": int64(5),
		"stages": map[string]any{
			"prod": map[string]any{
				"tables": []any{
					map[string]any{"tablename": "alarms"},
					map[string]any{"tablename": "alarm_events"},
				},
				"transforms": []any{},
			},
		},
		"read_stage": "prod",
	}
}

func TestAlarmsAppIsExported(t *testing.T) {
	if AlarmsApp != "alarms" {
		t.Errorf("AlarmsApp = %q", AlarmsApp)
	}
}

func TestConnectToAppReadsTheStageTheProviderNames(t *testing.T) {
	c := newConsumer(t)
	c.setResolve(alarmsResolveResult())
	app, err := c.ConnectToApp(bg, AlarmsApp)
	if err != nil {
		t.Fatal(err)
	}
	cfg := c.factory.all()[0].config()
	if realm := wamp.RealmName(cfg.SwarmKey, cfg.AppKey, cfg.Stage); realm != "realm-10-5-prod" {
		t.Errorf("realm %s", realm)
	}
	if app.Stage != "prod" {
		t.Errorf("stage %q", app.Stage)
	}
	if !reflect.DeepEqual(app.Tables, []TableInfo{{Tablename: "alarms"}, {Tablename: "alarm_events"}}) {
		t.Errorf("tables %#v", app.Tables)
	}
	cached := c.cached()
	if _, ok := cached["alarms:prod"]; !ok || len(cached) != 1 {
		t.Errorf("cache keys %v, want alarms:prod only", reflect.ValueOf(cached).MapKeys())
	}
}

func TestConnectToAppWithoutReadStageKeepsTheOwnStage(t *testing.T) {
	c := newConsumer(t)
	app, err := c.ConnectToApp(bg, "weatherstation")
	if err != nil {
		t.Fatal(err)
	}
	cfg := c.factory.all()[0].config()
	if realm := wamp.RealmName(cfg.SwarmKey, cfg.AppKey, cfg.Stage); realm != "realm-10-77-dev" {
		t.Errorf("realm %s", realm)
	}
	if app.Stage != "dev" || len(app.Transforms) != 1 {
		t.Errorf("stage %q transforms %#v", app.Stage, app.Transforms)
	}
}

func TestConnectToAppExplicitStageOtherThanTheReadStage(t *testing.T) {
	c := newConsumer(t)
	c.setResolve(alarmsResolveResult())
	_, err := c.ConnectToApp(bg, AlarmsApp, ConnectToAppOptions{Stage: "dev"})
	assertCrossAppError(t, err, CodeProviderNotInstalled)
	if n := len(c.factory.all()); n != 0 {
		t.Errorf("%d connections", n)
	}
}

func TestConnectToAppCacheServesNoOtherStage(t *testing.T) {
	c := newConsumer(t)
	c.setResolve(alarmsResolveResult())
	first, err := c.ConnectToApp(bg, AlarmsApp)
	if err != nil {
		t.Fatal(err)
	}
	prod, err := c.ConnectToApp(bg, AlarmsApp, ConnectToAppOptions{Stage: "prod"})
	if err != nil || prod != first {
		t.Errorf("explicit prod: %v (same handle: %v)", err, prod == first)
	}
	again, err := c.ConnectToApp(bg, AlarmsApp)
	if err != nil || again != first {
		t.Errorf("again: %v (same handle: %v)", err, again == first)
	}
	_, err = c.ConnectToApp(bg, AlarmsApp, ConnectToAppOptions{Stage: "dev"})
	assertCrossAppError(t, err, CodeProviderNotInstalled)
	if n := len(c.factory.all()); n != 1 {
		t.Errorf("%d connections", n)
	}
}

func TestConnectToAppExplicitStageSharingACallWithoutOne(t *testing.T) {
	c := newConsumer(t)
	c.setResolve(alarmsResolveResult())
	release := make(chan struct{})
	resolve := c.own.callFn
	var once sync.Once
	c.own.callFn = func(call fakeCall) (*wamp.Result, error) {
		if call.Procedure == uriAppAccessResolve {
			once.Do(func() { <-release }) // the first resolve waits
		}
		return resolve(call)
	}

	defaultApp := make(chan *ConsumedApp, 1)
	go func() {
		app, err := c.ConnectToApp(bg, AlarmsApp)
		if err != nil {
			t.Error(err)
		}
		defaultApp <- app
	}()
	eventually(t, "the attempt without a stage", func() bool { return len(c.cached()) == 1 })
	explicitErr := make(chan error, 1)
	go func() {
		_, err := c.ConnectToApp(bg, AlarmsApp, ConnectToAppOptions{Stage: "dev"})
		explicitErr <- err
	}()
	time.Sleep(10 * time.Millisecond) // let the explicit call queue up on the attempt
	close(release)

	if app := <-defaultApp; app == nil || app.Stage != "prod" {
		t.Errorf("without a stage: %v", app)
	}
	assertCrossAppError(t, <-explicitErr, CodeProviderNotInstalled)
	if n := len(c.factory.all()); n != 1 {
		t.Errorf("%d connections", n)
	}
}

func TestConnectToAllAppsHonoursTheReadStage(t *testing.T) {
	c := newConsumer(t)
	alarms := alarmsResolveResult()
	c.mu.Lock()
	c.list = append(listResult(), alarms)
	c.mu.Unlock()

	apps, err := c.ConnectToAllApps(bg)
	if err != nil {
		t.Fatal(err)
	}
	if got := appNames(apps); !reflect.DeepEqual(got, []string{"weatherstation", "vibration", "alarms"}) {
		t.Errorf("apps %v", got)
	}
	if a := apps[2]; a.Stage != "prod" {
		t.Errorf("alarms stage %q", a.Stage)
	}

	devOnly, err := c.ConnectToAllApps(bg, ConnectToAllAppsOptions{Stage: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	if got := appNames(devOnly); !reflect.DeepEqual(got, []string{"weatherstation", "vibration"}) {
		t.Errorf("explicit dev: %v", got)
	}
}
