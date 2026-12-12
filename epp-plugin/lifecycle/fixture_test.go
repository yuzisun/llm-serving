// Package lifecycle drives the real EPP (runner.Run, file discovery, real ext_proc gRPC server)
// with a client that plays Envoy, to see which of our hooks the framework dispatches on each
// request path. The plugin instance is captured so loads can be read directly.
package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extproc "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/llm-d/llm-d-router/cmd/epp/runner"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"

	"github.com/yuzisun/llm-serving/epp-plugin/blch"
)

var (
	once    sync.Once
	fx      *fixture
	fxErr   error
	capture = &captured{}
)

type captured struct {
	mu sync.Mutex
	pl *blch.Plugin
}

func (c *captured) get() *blch.Plugin { c.mu.Lock(); defer c.mu.Unlock(); return c.pl }

type fixture struct {
	grpcAddr string
	plugin   *blch.Plugin
	cancel   context.CancelFunc
	done     chan error
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

const configTmpl = `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- name: file-discovery
  type: file-discovery
  parameters:
    path: %q
    watchFile: false
- type: bounded-load-ch
  parameters:
    tentativeTTL: "2s"
- type: max-score-picker
- type: single-profile-handler
- name: metrics-source
  type: metrics-data-source
- name: metrics-extractor
  type: core-metrics-extractor
schedulingProfiles:
- name: default
  plugins:
  - pluginRef: bounded-load-ch
  - pluginRef: max-score-picker
dataLayer:
  injectDefaults: false
  discovery:
    endpoints:
      pluginRef: file-discovery
  sources:
  - pluginRef: metrics-source
    extractors:
    - pluginRef: metrics-extractor
`

// start launches the EPP once per test binary (runner.Run registers flags on a global set).
func start(t *testing.T) *fixture {
	t.Helper()
	once.Do(func() { fx, fxErr = launch() })
	if fxErr != nil {
		t.Fatalf("fixture: %v", fxErr)
	}
	return fx
}

func launch() (*fixture, error) {
	dir, err := os.MkdirTemp("", "epp-lifecycle")
	if err != nil {
		return nil, err
	}
	ep := filepath.Join(dir, "endpoints.yaml")
	eps := "endpoints:\n"
	for i := 0; i < 4; i++ {
		eps += fmt.Sprintf("  - name: p%d\n    namespace: ns\n    address: 127.0.0.1\n    port: \"%d\"\n", i, 18000+i)
	}
	if err := os.WriteFile(ep, []byte(eps), 0o644); err != nil {
		return nil, err
	}
	grpcPort, err := freePort()
	if err != nil {
		return nil, err
	}
	healthPort, err := freePort()
	if err != nil {
		return nil, err
	}

	// Wrap our factory so the test can reach the live plugin instance.
	fwkplugin.Register(blch.Type, fwkplugin.StabilityBeta,
		func(name string, p *json.Decoder, h fwkplugin.Handle) (fwkplugin.Plugin, error) {
			pl, err := blch.Factory(name, p, h)
			if err == nil {
				capture.mu.Lock()
				capture.pl = pl.(*blch.Plugin)
				capture.mu.Unlock()
			}
			return pl, err
		})

	os.Args = []string{"llm-serving-epp",
		"--config-text", fmt.Sprintf(configTmpl, ep),
		"--pool-name", "test-pool", "--pool-namespace", "ns",
		"--grpc-port", fmt.Sprint(grpcPort), "--grpc-health-port", fmt.Sprint(healthPort),
		"--metrics-port", "0", "--secure-serving=false", "--health-checking=true", "--enable-pprof=false",
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.NewRunner().WithExecutableName("llm-serving-epp").Run(ctx) }()

	hc, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", healthPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		return nil, err
	}
	failed := true
	defer func() {
		if failed {
			cancel()
		}
	}()
	defer hc.Close()
	deadline := time.Now().Add(30 * time.Second)
	for {
		select {
		case err := <-done:
			return nil, fmt.Errorf("EPP exited during startup: %v", err)
		default:
		}
		c, cc := context.WithTimeout(context.Background(), time.Second)
		r, herr := healthpb.NewHealthClient(hc).Check(c, &healthpb.HealthCheckRequest{})
		cc()
		if herr == nil && r.Status == healthpb.HealthCheckResponse_SERVING {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			return nil, fmt.Errorf("EPP did not become healthy: %v", herr)
		}
		time.Sleep(100 * time.Millisecond)
	}
	pl := capture.get()
	if pl == nil {
		return nil, fmt.Errorf("plugin instance was not created")
	}
	failed = false
	return &fixture{grpcAddr: fmt.Sprintf("127.0.0.1:%d", grpcPort), plugin: pl, cancel: cancel, done: done}, nil
}

// ---- a minimal Envoy stand-in ----

func hdrs(kv map[string]string, eos bool) *extproc.ProcessingRequest {
	var l []*corev3.HeaderValue
	for k, v := range kv {
		l = append(l, &corev3.HeaderValue{Key: k, Value: v})
	}
	return &extproc.ProcessingRequest{Request: &extproc.ProcessingRequest_RequestHeaders{
		RequestHeaders: &extproc.HttpHeaders{Headers: &corev3.HeaderMap{Headers: l}, EndOfStream: eos}}}
}

func body(b string, eos bool) *extproc.ProcessingRequest {
	return &extproc.ProcessingRequest{Request: &extproc.ProcessingRequest_RequestBody{
		RequestBody: &extproc.HttpBody{Body: []byte(b), EndOfStream: eos}}}
}

func respHdrs(status string, eos bool) *extproc.ProcessingRequest {
	return &extproc.ProcessingRequest{Request: &extproc.ProcessingRequest_ResponseHeaders{
		ResponseHeaders: &extproc.HttpHeaders{EndOfStream: eos, Headers: &corev3.HeaderMap{Headers: []*corev3.HeaderValue{
			{Key: ":status", Value: status}, {Key: "content-type", Value: "text/event-stream"}}}}}}
}

func respBody(b string, eos bool) *extproc.ProcessingRequest {
	return &extproc.ProcessingRequest{Request: &extproc.ProcessingRequest_ResponseBody{
		ResponseBody: &extproc.HttpBody{Body: []byte(b), EndOfStream: eos}}}
}

type stream struct {
	t      *testing.T
	cancel context.CancelFunc
	cli    extproc.ExternalProcessor_ProcessClient
	conn   *grpc.ClientConn

	mu    sync.Mutex
	resps []*extproc.ProcessingResponse
	err   error // terminal receive error (io.EOF, canceled, ...)
}

func (f *fixture) open(t *testing.T) *stream {
	t.Helper()
	conn, err := grpc.NewClient(f.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cli, err := extproc.NewExternalProcessorClient(conn).Process(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s := &stream{t: t, cancel: cancel, cli: cli, conn: conn}
	go func() { // background reader: the fake Envoy never blocks on the EPP's replies
		for {
			m, err := cli.Recv()
			s.mu.Lock()
			if err != nil {
				s.err = err
				s.mu.Unlock()
				return
			}
			s.resps = append(s.resps, m)
			s.mu.Unlock()
		}
	}()
	t.Cleanup(func() { cancel(); conn.Close() })
	return s
}

func (s *stream) responses() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.resps) }

func (s *stream) waitResponses(n int) {
	s.t.Helper()
	eventually(s.t, fmt.Sprintf("%d EPP responses", n), func() bool { return s.responses() >= n })
}

func (s *stream) lastErr() error { s.mu.Lock(); defer s.mu.Unlock(); return s.err }

func (s *stream) send(m *extproc.ProcessingRequest) {
	s.t.Helper()
	if err := s.cli.Send(m); err != nil {
		s.t.Fatalf("send: %v", err)
	}
}

// recv returns the next response or fails after a timeout.
func (s *stream) recv() *extproc.ProcessingResponse {
	s.t.Helper()
	type r struct {
		m   *extproc.ProcessingResponse
		err error
	}
	ch := make(chan r, 1)
	go func() { m, err := s.cli.Recv(); ch <- r{m, err} }()
	select {
	case x := <-ch:
		if x.err != nil {
			s.t.Fatalf("recv: %v", x.err)
		}
		return x.m
	case <-time.After(10 * time.Second):
		s.t.Fatal("recv timeout")
		return nil
	}
}

func chatBody(system string) string {
	b, _ := json.Marshal(map[string]any{
		"model": "m", "stream": true,
		"messages": []map[string]string{{"role": "system", "content": system}, {"role": "user", "content": "hi"}},
	})
	return string(b)
}

func reqHeaders(id, key string) map[string]string {
	h := map[string]string{":method": "POST", ":path": "/v1/chat/completions", ":authority": "x",
		"content-type": "application/json", "x-request-id": id}
	if key != "" {
		h["x-prefix-key"] = key
	}
	return h
}

func totalLoad(pl *blch.Plugin) int {
	n := 0
	for _, node := range pl.Nodes() {
		n += pl.Load(node)
	}
	return n
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}
