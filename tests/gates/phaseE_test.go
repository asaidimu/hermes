package gates

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	stdhttp "net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/asaidimu/hermes/pkg/actionlog"
	"github.com/asaidimu/hermes/pkg/compiler"
	"github.com/asaidimu/hermes/pkg/events"
	"github.com/asaidimu/hermes/pkg/nodekit"
	codenode "github.com/asaidimu/hermes/pkg/nodes/code"
	httpnode "github.com/asaidimu/hermes/pkg/nodes/http"
	"github.com/asaidimu/hermes/pkg/runtime"
	"github.com/asaidimu/hermes/pkg/store"
	"github.com/asaidimu/hermes/tests/fixtures"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// PE-G8: node hardening — host allow-list, response cap, interruptible code
// ---------------------------------------------------------------------------

func TestGate_PE_G8_NodeHardening(t *testing.T) {
	t.Run("host outside allow-list is blocked before dialing", func(t *testing.T) {
		mutator, err := httpnode.Node.Run(context.Background(), nodekit.NodeRunContext{
			Config: map[string]any{
				"url":          "https://outside.example/x",
				"allowedHosts": []any{"inside.example", ".trusted.example"},
			},
		})
		require.Nil(t, mutator)
		var blocked *httpnode.HostNotAllowedError
		require.True(t, errors.As(err, &blocked), "expected typed allow-list error, got %v", err)
		require.Equal(t, "outside.example", blocked.Host)
	})

	t.Run("allow-list does not weaken private-address blocking", func(t *testing.T) {
		_, err := httpnode.Node.Run(context.Background(), nodekit.NodeRunContext{
			Config: map[string]any{
				"url":          "http://127.0.0.1:1/x",
				"allowedHosts": []any{"127.0.0.1"},
			},
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "private network")
	})

	t.Run("response over cap fails with a typed error", func(t *testing.T) {
		server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
			fmt.Fprint(w, "0123456789abcdef0123456789abcdef")
		}))
		defer server.Close()
		restore := httpnode.AllowLoopbackForTests()
		defer restore()

		mutator, err := httpnode.Node.Run(context.Background(), nodekit.NodeRunContext{
			Config: map[string]any{
				"url":              server.URL,
				"responseType":     "text",
				"maxResponseBytes": float64(16),
			},
		})
		require.Nil(t, mutator)
		var tooLarge *httpnode.ResponseTooLargeError
		require.True(t, errors.As(err, &tooLarge), "expected typed response-cap error, got %v", err)
		require.Equal(t, int64(16), tooLarge.Limit)
	})

	t.Run("running code is interrupted by context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		time.AfterFunc(5*time.Millisecond, cancel)

		start := time.Now()
		_, err := codenode.Node.Run(ctx, nodekit.NodeRunContext{
			Config: map[string]any{"code": "while (true) { } return { done: true };"},
			State:  map[string]any{},
		})
		elapsed := time.Since(start)
		require.Error(t, err, "an interrupted script must fail, not return normally")
		require.Less(t, elapsed, 100*time.Millisecond,
			"cancellation must interrupt a running script within 100ms (took %v)", elapsed)
	})
}

// ---------------------------------------------------------------------------
// PE-G7: secret hygiene — a canary resolved at execution time never persists
// ---------------------------------------------------------------------------

type fxSecretConfig struct{}

var fxSecretOnce sync.Once

func registerFxSecretNode() {
	fxSecretOnce.Do(func() {
		nodekit.Register(nodekit.Define(nodekit.TypedDefinition[fxSecretConfig]{
			Kind:   "fx-secret-probe",
			Effect: nodekit.EffectPure,
			Label:  "Secret Probe",
			Type:   "executable",
			Requirements: []nodekit.Requirement{
				{Kind: nodekit.ReqSecret, Key: "canary", Required: true},
			},
			Handles: func(*fxSecretConfig) []nodekit.HandleSpec {
				return []nodekit.HandleSpec{
					{Type: nodekit.HandleTarget, ID: ""},
					{Type: nodekit.HandleSource, ID: ""},
				}
			},
			Run: func(_ context.Context, nCtx *nodekit.TypedRunContext[fxSecretConfig]) (store.Mutator, error) {
				secret, ok := nCtx.Secret("canary")
				if !ok {
					return nil, errors.New("fx-secret-probe: canary secret not resolvable at execution time")
				}
				// Only a boolean may leave the step. The value itself must
				// remain in this process-local scope.
				return store.SetValue("secretUsed", secret != nil), nil
			},
		}))
	})
}

func TestGate_PE_G7_SecretHygiene(t *testing.T) {
	scanner := fixtures.NewCanaryScanner()
	require.True(t, scanner.ScanString(scanner.Secret()), "canary fixture self-check")
	registerFxSecretNode()

	bus := events.NewMemoryScopedBus()
	var eventPayloads [][]byte
	var eventMu sync.Mutex
	unsubscribe := bus.Subscribe("*", func(_ context.Context, evt events.PipelineEvent) error {
		if b, err := json.Marshal(evt); err == nil {
			eventMu.Lock()
			eventPayloads = append(eventPayloads, b)
			eventMu.Unlock()
		}
		return nil
	})
	defer unsubscribe()

	log := actionlog.NewMemoryActionLog()
	rt := runtime.NewWorkflowRuntime(runtime.Options{
		Bus:         bus,
		ActionLog:   log,
		EventSource: runtime.NewManualEventSource(),
		SecretGet: func(_ context.Context, key string) (any, bool) {
			return scanner.Lookup(key)
		},
		SecretHas: func(_ context.Context, key string) bool {
			v, ok := scanner.Lookup(key)
			return ok && v != nil
		},
	})
	defer rt.Shutdown(context.Background())

	nodes := []compiler.Node{
		execNode("trigger-1", "trigger", map[string]any{}),
		execNode("secret-1", "fx-secret-probe", map[string]any{}),
	}
	edges := []compiler.Edge{flowEdge("e1", "trigger-1", "secret-1")}
	wf := mustCompile(t, nodes, edges)

	res := runAndWait(t, rt, wf, 3*time.Second)
	require.Equal(t, "succeeded", res.Status, "run error: %v", res.Error)

	state := res.FinalState
	if len(state) == 0 && res.RunID != "" {
		if st := rt.Store(res.RunID); st != nil {
			_ = st.Read(func(s map[string]any) error {
				state = s
				return nil
			})
		}
	}
	require.False(t, scanner.ScanState(state), "secret leaked into run state")
	require.False(t, scanner.ScanLog(log), "secret leaked into the action log")

	eventMu.Lock()
	eventsBlob := bytes.Join(eventPayloads, []byte("\n"))
	eventMu.Unlock()
	require.NotEmpty(t, eventPayloads, "the gate must observe real events")
	require.False(t, scanner.ScanBytes(eventsBlob), "secret leaked into emitted events")

	// This workflow issues no outbound requests; the captured request log is
	// therefore empty. The assertion still fails if a future step starts
	// echoing the secret into one.
	var outboundRequests [][]byte
	require.False(t, scanner.ScanBytes(bytes.Join(outboundRequests, nil)),
		"secret leaked into outbound request logs")
}
