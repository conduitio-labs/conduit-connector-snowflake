// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	snowflake "github.com/conduitio-labs/conduit-connector-snowflake"
	"github.com/conduitio-labs/conduit-connector-snowflake/source"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// fakeSnowflake speaks just enough of the Snowflake REST protocol (over plain
// HTTP) for the connector to log in, ping and run its statements. A statement
// whose text contains hangOn blocks until the client aborts the request, which
// is what gosnowflake does when the statement's context is cancelled.
type fakeSnowflake struct {
	srv *httptest.Server

	hangOn  atomic.Value // string: substring of the SQL text that blocks
	logins  atomic.Int32
	logouts atomic.Int32
	fail    string // substring of the SQL text that fails (set before use)
	reached chan struct{}
	signal  atomic.Bool
	release chan struct{}
}

func newFakeSnowflake(t *testing.T, hangOn string) *fakeSnowflake {
	t.Helper()

	f := &fakeSnowflake{reached: make(chan struct{}), release: make(chan struct{})}
	f.hangOn.Store(hangOn)
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	t.Cleanup(func() { close(f.release) }) // runs first: frees a handler still blocked

	return f
}

func (f *fakeSnowflake) handle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	switch {
	case strings.HasPrefix(r.URL.Path, "/session/v1/login-request"):
		f.logins.Add(1)
		_, _ = io.WriteString(w, `{"success":true,"code":"","data":{"token":"t","masterToken":"m",`+
			`"validity":3600,"masterValidity":3600,"sessionId":1,"parameters":[],`+
			`"sessionInfo":{"databaseName":"DB","schemaName":"S","warehouseName":"W","roleName":"R"}}}`)
	case strings.HasPrefix(r.URL.Path, "/queries/v1/query-request"):
		var body struct {
			SQLText string `json:"sqlText"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)

		if f.fail != "" && strings.Contains(body.SQLText, f.fail) {
			_, _ = io.WriteString(w, `{"success":false,"code":"002003","message":"does not exist"}`)

			return
		}

		if h, _ := f.hangOn.Load().(string); h != "" && strings.Contains(body.SQLText, h) {
			if f.signal.CompareAndSwap(false, true) {
				close(f.reached)
			}
			select {
			case <-r.Context().Done():
			case <-f.release:
			}

			return
		}

		// One row for SELECT 1 and SHOW TABLES (the tracking table "exists"), no
		// rows for the rest.
		rowset := `[]`
		if strings.HasPrefix(body.SQLText, "SELECT 1") || strings.HasPrefix(body.SQLText, "SHOW TABLES") {
			rowset = `[["1"]]`
		}
		_, _ = io.WriteString(w, `{"success":true,"code":"","data":{"parameters":[],`+
			`"rowtype":[{"name":"C","type":"fixed","scale":0,"precision":1,"nullable":true,"length":null,"byteLength":null}],`+
			`"rowset":`+rowset+`,"total":1,"returned":1,"queryId":"q","queryResultFormat":"json",`+
			`"statementTypeId":4096}}`)
	case r.URL.Path == "/session" && r.URL.Query().Get("delete") == "true":
		f.logouts.Add(1)
		_, _ = io.WriteString(w, `{"success":true,"code":"","data":{}}`)
	default:
		// abort-request, logout, heartbeat and friends
		_, _ = io.WriteString(w, `{"success":true,"code":"","data":{}}`)
	}
}

func (f *fakeSnowflake) dsn() string {
	u, _ := url.Parse(f.srv.URL)

	return fmt.Sprintf("u:p@%s/DB/S?account=a&protocol=http&warehouse=W&loginTimeout=5&requestTimeout=0&ocspFailOpen=true",
		u.Host)
}

func (f *fakeSnowflake) config(extra map[string]string) map[string]string {
	cfg := map[string]string{
		"snowflake.url":            f.dsn(),
		"snowflake.table":          "T",
		"snowflake.primaryKeys":    "ID",
		"snowflake.orderingColumn": "ID",
		// no schema service in a unit test
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}
	for k, v := range extra {
		cfg[k] = v
	}

	return cfg
}

// blockedIn fails unless some goroutine's stack mentions fn within 5 s, so a
// test cannot pass vacuously because the code under test never reached the
// blocking site.
func blockedIn(t *testing.T, fn string) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		buf := make([]byte, 1<<20)
		buf = buf[:runtime.Stack(buf, true)]
		if strings.Contains(string(buf), fn) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no goroutine is blocked in %s", fn)
}

// memStream is an in-memory pconnector.SourceRunStream.
type memStream struct {
	ctx    context.Context
	toHost chan struct{ pconnector.SourceRunResponse }
	acks   chan pconnector.SourceRunRequest
}

func newMemStream(ctx context.Context) *memStream {
	return &memStream{
		ctx:    ctx,
		toHost: make(chan struct{ pconnector.SourceRunResponse }, 16),
		acks:   make(chan pconnector.SourceRunRequest, 16),
	}
}

func (s *memStream) Client() pconnector.SourceRunStreamClient { return (*memClient)(s) }
func (s *memStream) Server() pconnector.SourceRunStreamServer { return (*memServer)(s) }

type (
	memClient memStream
	memServer memStream
)

func (c *memClient) Send(r pconnector.SourceRunRequest) error {
	select {
	case c.acks <- r:
		return nil
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
}

func (c *memClient) Recv() (pconnector.SourceRunResponse, error) {
	select {
	case r := <-c.toHost:
		return r.SourceRunResponse, nil
	case <-c.ctx.Done():
		return pconnector.SourceRunResponse{}, c.ctx.Err()
	}
}

func (c *memServer) Send(r pconnector.SourceRunResponse) error {
	select {
	case c.toHost <- struct{ pconnector.SourceRunResponse }{r}:
		return nil
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
}

func (c *memServer) Recv() (pconnector.SourceRunRequest, error) {
	select {
	case r := <-c.acks:
		return r, nil
	case <-c.ctx.Done():
		return pconnector.SourceRunRequest{}, c.ctx.Err()
	}
}

// newPlugin returns the connector's source behind the SDK's real plugin
// adapter, which is what the engine talks to: it cancels the Open and Read
// contexts at Teardown and bounds the wait for a Read that does not return.
// withMiddleware additionally wraps the source in the SDK middleware, as a
// connector that switches batching on does.
func newPlugin(withMiddleware bool) pconnector.SourcePlugin {
	src := snowflake.Connector.NewSource()
	if withMiddleware {
		src = sdk.SourceWithMiddleware(src)
	}

	return sdk.NewSourcePlugin(src, pconnector.PluginConfig{}, snowflake.Connector.NewSpecification().SourceParams)
}

// TestSourceTeardownContract runs Teardown while the source is blocked inside a
// Snowflake statement, in Open and in Read, for the default (passthrough) and
// for batching on. Teardown must return within 5 s without an error, the
// blocked call must return, and Open after Teardown must fail.
func TestSourceTeardownContract(t *testing.T) {
	cases := []struct {
		name     string
		hangOn   string
		stack    string // function the blocked goroutine must be in
		cfg      map[string]string
		inOpen   bool
		batching bool
	}{
		{name: "open blocked creating the stream", hangOn: "CREATE STREAM", stack: "(*Snowflake).CreateStream", inOpen: true},
		{name: "cdc read blocked consuming the stream", hangOn: "INSERT INTO", stack: "(*Snowflake).GetTrackingData"},
		{
			name: "snapshot read blocked selecting rows", hangOn: "ORDER BY", stack: "(*Snowflake).GetRows",
			cfg: map[string]string{"snowflake.snapshot": "true"},
		},
		{
			name: "cdc read blocked, batching on", hangOn: "INSERT INTO", stack: "(*Snowflake).GetTrackingData",
			cfg: map[string]string{"sdk.batch.size": "10", "sdk.batch.delay": "100ms"}, batching: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()

			// The fake only starts blocking once armed; for Read cases the
			// source must open cleanly first.
			f := newFakeSnowflake(t, "")
			plug := newPlugin(tc.batching)
			_, err := plug.Configure(ctx, pconnector.SourceConfigureRequest{Config: f.config(tc.cfg)})
			is.NoErr(err)

			if tc.inOpen {
				// The adapter holds its state lock for the whole Open, so the
				// engine's way out of a stuck Open is cancelling the Open call;
				// Teardown follows. The adapter derives the connector's Open ctx
				// from the call's ctx until Open returns.
				openCtx, cancelOpen := context.WithCancel(ctx)
				defer cancelOpen()
				f.hangOn.Store(tc.hangOn)
				openErr := make(chan error, 1)
				go func() {
					_, err := plug.Open(openCtx, pconnector.SourceOpenRequest{})
					openErr <- err
				}()
				blockedIn(t, tc.stack)
				awaitSignal(t, f.reached)

				cancelOpen()
				teardownWithin(t, plug, nil)

				select {
				case err := <-openErr:
					is.True(err != nil) // Open was cancelled, not completed
				case <-time.After(5 * time.Second):
					t.Fatal("Open did not return after Teardown")
				}
			} else {
				_, err = plug.Open(ctx, pconnector.SourceOpenRequest{})
				is.NoErr(err)

				// The stream has its own ctx: the engine closes it after the
				// connector has stopped, and cancelling Run's ctx would cancel
				// the read too and hide a Read that ignores Teardown.
				streamCtx, closeStream := context.WithCancel(ctx)
				defer closeStream()
				stream := newMemStream(streamCtx)
				runErr := make(chan error, 1)
				f.hangOn.Store(tc.hangOn)
				go func() { runErr <- plug.Run(ctx, stream) }()
				blockedIn(t, tc.stack)
				awaitSignal(t, f.reached)

				teardownWithin(t, plug, closeStream)

				select {
				case err := <-runErr:
					t.Logf("Run returned: %v", err)
				case <-time.After(5 * time.Second):
					t.Fatal("Run did not return after Teardown")
				}
			}

			// Open after Teardown errors.
			_, err = plug.Open(ctx, pconnector.SourceOpenRequest{})
			is.True(err != nil)
		})
	}
}

// TestSourceTeardown_WithoutOpen: Teardown on a source that never opened must
// not panic and must not return an error; neither must Teardown after a failed
// Open (no iterator, connection already closed by New).
func TestSourceTeardown_WithoutOpen(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	f := newFakeSnowflake(t, "")
	plug := newPlugin(false)
	_, err := plug.Configure(ctx, pconnector.SourceConfigureRequest{Config: f.config(nil)})
	is.NoErr(err)
	teardownWithin(t, plug, nil)
	_, err = plug.Open(ctx, pconnector.SourceOpenRequest{})
	is.True(err != nil)

	// A failed Open: the statement errors out instead of hanging.
	f2 := newFakeSnowflake(t, "")
	f2.fail = "CREATE STREAM"
	plug2 := newPlugin(false)
	_, err = plug2.Configure(ctx, pconnector.SourceConfigureRequest{Config: f2.config(nil)})
	is.NoErr(err)
	_, err = plug2.Open(ctx, pconnector.SourceOpenRequest{})
	is.True(err != nil) // Open failed
	teardownWithin(t, plug2, nil)

	// The failed Open must not leave its Snowflake session behind: the SDK does
	// not call Teardown for it, so New has to close what it opened.
	deadline := time.Now().Add(3 * time.Second)
	for f2.logouts.Load() < f2.logins.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	is.True(f2.logins.Load() > 0)
	is.Equal(f2.logouts.Load(), f2.logins.Load()) // every session opened was closed
}

// TestSourceBatchDefaults: the source stays in passthrough by default. SDK
// v0.18 defaults sdk.batch.size to 100; NewSource pins both to 0 on purpose.
// This test fails if a later SDK bump or a refactor flips that.
func TestSourceBatchDefaults(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	params := snowflake.Connector.NewSpecification().SourceParams

	// The pin in NewSource is what the spec generator turns into the
	// connector.yaml default.
	cfg, ok := source.NewSource().Config().(*source.Config)
	is.True(ok)
	is.True(cfg.DefaultSourceMiddleware.BatchSize != nil)
	is.Equal(*cfg.DefaultSourceMiddleware.BatchSize, 0)
	is.True(cfg.BatchDelay != nil)
	is.Equal(*cfg.BatchDelay, time.Duration(0))

	// Parsing a config that does not mention sdk.batch.* keeps the effective
	// values at 0, also when the source is wrapped in the SDK middleware.
	wrapped := sdk.SourceWithMiddleware(source.NewSource())
	in := map[string]string{"snowflake.url": "x", "snowflake.table": "T"}
	err := sdk.Util.ParseConfig(ctx, in, wrapped.Config(), params)
	is.NoErr(err)
	cfg, ok = wrapped.Config().(*source.Config)
	is.True(ok)
	is.Equal(*cfg.DefaultSourceMiddleware.BatchSize, 0)
	is.Equal(*cfg.BatchDelay, time.Duration(0))

	// And the spec the user reads (connector.yaml, README) says the same.
	is.Equal(params["sdk.batch.size"].Default, "0")
	is.Equal(params["sdk.batch.delay"].Default, "0s")
}

func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("the connector never reached the blocking statement")
	}
}

// teardownWithin runs Teardown and fails if it does not return within 5 s.
// afterStart, if set, runs shortly after Teardown has begun.
func teardownWithin(t *testing.T, plug pconnector.SourcePlugin, afterStart func()) {
	t.Helper()

	if afterStart != nil {
		timer := time.AfterFunc(300*time.Millisecond, afterStart)
		defer timer.Stop()
	}

	done := make(chan error, 1)
	go func() {
		_, err := plug.Teardown(context.Background(), pconnector.SourceTeardownRequest{})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Teardown: %v", err)
		}
	case <-time.After(5 * time.Second):
		buf := make([]byte, 1<<20)
		t.Fatalf("Teardown did not return within 5s\n%s", buf[:runtime.Stack(buf, true)])
	}
}
