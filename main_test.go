package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/stretchr/testify/require"
)

func listenTCP(t *testing.T, addr string) *net.TCPListener {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l.(*net.TCPListener)
}

type processLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *processLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *processLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

type childProcess struct {
	cmd  *exec.Cmd
	log  processLog
	done chan struct{}
	err  error // read only after done closes
}

func processConfig(seed string, mirror bool) config.KMonConfig {
	cfg := config.KMonConfig{
		ProducerKafkaConfig:     &config.KafkaConfig{SeedBrokers: []string{seed}},
		ProducerMonitoringTopic: "process-test",
	}
	if mirror {
		cfg.ConsumerKafkaConfig = &config.KafkaConfig{SeedBrokers: []string{seed}}
		cfg.ConsumerMonitoringTopic = "private-destination"
	}
	return cfg
}

func launch(t *testing.T, binary, path string, data []byte, port int, timeout time.Duration, args ...string) *childProcess {
	t.Helper()
	return launchEnv(t, nil, binary, path, data, port, timeout, args...)
}

// launchEnv adds variables to the child's environment only. Parallel tests
// cannot change their own.
func launchEnv(t *testing.T, env []string, binary, path string, data []byte, port int, timeout time.Duration, args ...string) *childProcess {
	t.Helper()
	dir := t.TempDir()
	if path == "" {
		path = "config.yaml"
	} else {
		args = append(args, "-config.path", path)
	}
	if data != nil {
		require.NoError(t, os.WriteFile(filepath.Join(dir, path), data, 0600))
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	args = append(args, "-metrics.port", strconv.Itoa(port))
	cmd := exec.CommandContext(ctx, binary, args...)
	child := &childProcess{cmd: cmd, done: make(chan struct{})}
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = &child.log, &child.log
	t.Cleanup(func() {
		cancel()
		if cmd.Process != nil {
			<-child.done
		}
		if t.Failed() {
			t.Log(child.log.String())
		}
	})
	require.NoError(t, cmd.Start())
	go func() {
		child.err = cmd.Wait()
		close(child.done)
	}()
	return child
}

func (p *childProcess) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()
	select {
	case <-p.done:
		return p.err
	case <-time.After(timeout):
		t.Fatalf("process still running after %v", timeout)
		return nil
	}
}

// After the child exits, a connection of our own marks the end of the seed's
// accept queue. This counts even short-lived connections without a sleep.
func seedConnections(t *testing.T, seed *net.TCPListener) int {
	t.Helper()
	end, err := net.DialTimeout("tcp", seed.Addr().String(), time.Second)
	require.NoError(t, err)
	defer end.Close()
	require.NoError(t, seed.SetDeadline(time.Now().Add(time.Second)))
	for n := 0; ; n++ {
		conn, err := seed.Accept()
		require.NoError(t, err)
		require.NoError(t, conn.Close())
		if conn.RemoteAddr().String() == end.LocalAddr().String() {
			return n
		}
	}
}

type httpResult struct {
	path, body, contentType string
	status                  int
	err                     error
}

func request(base, path string) httpResult {
	// Concurrent requests must leave no speculative idle dials at shutdown.
	client := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Get(base + path)
	if err != nil {
		return httpResult{path: path, err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return httpResult{path, string(body), resp.Header.Get("Content-Type"), resp.StatusCode, err}
}

func get(url string) (string, error) {
	r := request(url, "")
	if r.err == nil && r.status != http.StatusOK {
		r.err = fmt.Errorf("GET %s: %d", url, r.status)
	}
	return r.body, r.err
}

func checkEndpoints(t *testing.T, base string, ready bool) string {
	t.Helper()
	paths := []string{"/healthz", "/ready", "/metrics", "/"}
	results := make(chan httpResult, len(paths))
	for _, path := range paths {
		go func() { results <- request(base, path) }()
	}
	var metrics string
	for range paths {
		r := await(t, results)
		require.NoError(t, r.err, r.path)
		switch r.path {
		case "/":
			require.Equal(t, http.StatusNotFound, r.status)
		case "/metrics":
			require.Equal(t, http.StatusOK, r.status)
			require.Contains(t, r.body, "go_goroutines ")
			metrics = r.body
		case "/healthz", "/ready":
			require.Equal(t, "text/plain; charset=utf-8", r.contentType)
			if r.path == "/healthz" {
				require.Equal(t, http.StatusOK, r.status)
				require.Equal(t, "ok", r.body)
			} else if ready {
				require.Equal(t, http.StatusOK, r.status)
				require.Equal(t, "ready", r.body)
			} else {
				require.Equal(t, http.StatusServiceUnavailable, r.status)
				require.Equal(t, "not ready", r.body)
			}
		}
	}
	return metrics
}

func TestHealthHandlers(t *testing.T) {
	var ready atomic.Bool
	var calls atomic.Int32
	server := httptest.NewServer(monitoringMux(func() bool {
		calls.Add(1)
		return ready.Load()
	}))
	t.Cleanup(server.Close)
	for _, fresh := range []bool{false, true, false, true} {
		ready.Store(fresh)
		for range 3 {
			checkEndpoints(t, server.URL, fresh)
		}
		require.Equal(t, int32(3), calls.Swap(0))
	}
}

func (p *childProcess) metricsPort(t *testing.T) string {
	t.Helper()
	bound := regexp.MustCompile(`Starting Prometheus metrics server on [^"\s]+:([1-9][0-9]*)`)
	require.Eventually(t, func() bool {
		logs := p.log.String()
		return bound.MatchString(logs) && strings.Contains(logs, "kmon started")
	}, 3*time.Second, 10*time.Millisecond)
	return bound.FindStringSubmatch(p.log.String())[1]
}

func (p *childProcess) stop(t *testing.T, sig os.Signal, port string) {
	t.Helper()
	require.NoError(t, p.cmd.Process.Signal(sig))
	require.NoError(t, p.wait(t, 6*time.Second))
	require.Contains(t, p.log.String(), "kmon stopped")
	listenTCP(t, ":"+port)
}

// Match the entire set of kmon samples so even a zero-valued partition
// child or a label on one of the process metrics fails the check.
func startupFailures(t *testing.T, port string) int {
	t.Helper()
	body := checkEndpoints(t, "http://127.0.0.1:"+port, false)
	var samples []string
	var failures int
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "kmon_") {
			samples = append(samples, line)
		}
		if value, ok := strings.CutPrefix(line, "kmon_reconciliation_failures_total "); ok {
			var err error
			failures, err = strconv.Atoi(value)
			require.NoError(t, err)
		}
	}
	require.ElementsMatch(t, []string{
		"kmon_monitor_present 0",
		"kmon_last_successful_reconciliation_timestamp_seconds 0",
		"kmon_reconciliation_failures_total " + strconv.Itoa(failures),
		"kmon_sample_period_seconds 0.1",
		"kmon_sample_batches_total 0",
		"kmon_missed_sample_batches_total 0",
	}, samples)
	return failures
}

func buildBinary(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "kmon")
	output, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput()
	require.NoError(t, err, "%s", output)
	return binary
}

// checkFailure requires a startup failure without any connection to the seed.
func checkFailure(t *testing.T, child *childProcess, seed *net.TCPListener) string {
	t.Helper()
	var exit *exec.ExitError
	require.ErrorAs(t, child.wait(t, 3*time.Second), &exit)
	require.Equal(t, 1, exit.ExitCode())
	logs := child.log.String()
	require.NotContains(t, logs, seed.Addr().String())
	for _, msg := range []string{"Starting Prometheus", "kmon started", "reconcile topic", "Starting monitor instance"} {
		require.NotContains(t, logs, msg)
	}
	require.Zero(t, seedConnections(t, seed))
	return logs
}

func TestProcess(t *testing.T) {
	binary := buildBinary(t)

	checkBindFailure := func(t *testing.T, port int, cause string, topic string) {
		t.Helper()
		seed := listenTCP(t, "127.0.0.1:0")
		cfg := processConfig(seed.Addr().String(), false)
		cfg.ProducerMonitoringTopic = topic
		child := launch(t, binary, "test.json", []byte(cfg.String()), port, 15*time.Second)
		logs := checkFailure(t, child, seed)
		require.Contains(t, logs, "test.json")
		require.Contains(t, logs, fmt.Sprintf(":%d", port))
		require.Contains(t, logs, cause)
		require.NotContains(t, logs, "producerMonitoringTopic")
	}
	t.Run("collision", func(t *testing.T) {
		held := listenTCP(t, ":0")
		port := held.Addr().(*net.TCPAddr).Port
		checkBindFailure(t, port, syscall.EADDRINUSE.Error(), "process-test")
		checkBindFailure(t, port, syscall.EADDRINUSE.Error(), "invalid/topic")
	})
	t.Run("invalid port", func(t *testing.T) {
		checkBindFailure(t, 70000, "invalid port", "process-test")
	})

	t.Run("help", func(t *testing.T) {
		child := launch(t, binary, "", nil, 0, 15*time.Second, "-help")
		require.NoError(t, child.wait(t, 3*time.Second))
		logs := child.log.String()
		require.Contains(t, logs, "-config.path")
		require.Contains(t, logs, `Path to a JSON configuration file (one object, regardless of extension) (default "config.yaml")`)
	})

	t.Run("read and decode before bind", func(t *testing.T) {
		held := listenTCP(t, ":0")
		const source = `"producerKafkaConfig":{"seedBrokers":["SEED"]},"producerMonitoringTopic":"private-source"`
		for _, debug := range []bool{false, true} {
			// Exercise a free port and a collision. A parse error must win in both cases.
			port := 0
			if debug {
				port = held.Addr().(*net.TCPAddr).Port
			}
			flag := fmt.Sprintf("-debug=%t", debug)
			t.Run("missing file/"+flag, func(t *testing.T) {
				seed := listenTCP(t, "127.0.0.1:0")
				child := launch(t, binary, "missing.json", nil, port, 15*time.Second, flag)
				logs := checkFailure(t, child, seed)
				require.Contains(t, logs, "failed to read config file")
				require.Contains(t, logs, "missing.json")
				require.NotContains(t, logs, "failed to parse")
			})
			for _, tc := range []struct {
				name, input, detail string
			}{
				{"YAML", "producerMonitoringTopic: private-source", "invalid syntax"},
				{"malformed", `{` + source + `,}`, "invalid syntax"},
				{"typo", `{` + source + `,"sampleFrequencyMillis":"private-value"}`, "sampleFrequencyMillis"},
				{"TLS", `{` + source + `,"tls":"private-value"}`, "tls"},
				{"SASL", `{` + source + `,"sasl":"private-value"}`, "sasl"},
				{"producer key", `{"producerKafkaConfig":{"seedBrokers":["SEED"],"sasl":"private-value"},"producerMonitoringTopic":"private-source"}`, "sasl"},
				{"consumer key", `{` + source + `,"consumerKafkaConfig":{"seedBrokers":["SEED"],"extra":"private-value"},"consumerMonitoringTopic":"private-destination"}`, "extra"},
				{"trailing", `{` + source + `} null`, "trailing input"},
				{"null", "null", "one JSON configuration object"},
				{"null frequency", `{` + source + `,"sampleFrequencyMs":null}`, "sampleFrequencyMs expected integer"},
				{"null window", `{` + source + `,"statsWindowSeconds":null}`, "statsWindowSeconds expected integer"},
				{"null reconciliation", `{` + source + `,"topicReconciliationFrequencyMin":null}`, "topicReconciliationFrequencyMin expected integer"},
				{"wrong type", `{` + source + `,"statsWindowSeconds":"private-value"}`, "statsWindowSeconds"},
				{"overflow", `{` + source + `,"sampleFrequencyMs":987654321098765432109876}`, "sampleFrequencyMs"},
			} {
				t.Run(tc.name+"/"+flag, func(t *testing.T) {
					seed := listenTCP(t, "127.0.0.1:0")
					data := strings.ReplaceAll(tc.input, "SEED", seed.Addr().String())
					child := launch(t, binary, "test.json", []byte(data), port, 15*time.Second, flag)
					logs := checkFailure(t, child, seed)
					require.Contains(t, logs, "one JSON configuration object is required")
					require.Contains(t, logs, tc.detail)
					require.NotContains(t, logs, "private-")
					require.NotContains(t, logs, "987654321098765432109876")
					require.NotContains(t, logs, "failed to bind")
				})
			}
		}
	})

	for _, tc := range []struct {
		name, field, secret string
		mirror              bool
		change              func(*config.KMonConfig)
	}{
		{"empty source", "producerMonitoringTopic", "private-destination", true, func(c *config.KMonConfig) {
			c.ProducerMonitoringTopic = ""
		}},
		{"invalid source", "producerMonitoringTopic", "private-source", false, func(c *config.KMonConfig) {
			c.ProducerMonitoringTopic = "private-source/name"
		}},
		{"long mirror source", "producerMonitoringTopic", "private-source", true, func(c *config.KMonConfig) {
			c.ProducerMonitoringTopic = "private-source" + strings.Repeat("x", 250-len("private-source"))
		}},
		{"destination", "consumerMonitoringTopic", "private-destination", true, func(c *config.KMonConfig) {
			c.ConsumerMonitoringTopic = "private-destination/name"
		}},
		{"host", "producerKafkaConfig.seedBrokers", "private-host", false, func(c *config.KMonConfig) {
			c.ProducerKafkaConfig.SeedBrokers = append(c.ProducerKafkaConfig.SeedBrokers, "private-host@broker")
		}},
		{"port", "consumerKafkaConfig.seedBrokers", "private-port", true, func(c *config.KMonConfig) {
			c.ConsumerKafkaConfig.SeedBrokers = []string{"127.0.0.1:private-port"}
		}},
		{"sample", "sampleFrequencyMs", "-731943", false, func(c *config.KMonConfig) {
			c.SampleFrequencyMs = -731943
		}},
		{"window", "statsWindowSeconds", "-841952", true, func(c *config.KMonConfig) {
			c.StatsWindowSeconds = -841952
		}},
		{"reconciliation", "topicReconciliationFrequencyMin", "987654321", false, func(c *config.KMonConfig) {
			c.TopicReconciliationFrequencyMin = 987654321
		}},
	} {
		for _, debug := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/debug=%t", tc.name, debug), func(t *testing.T) {
				seed := listenTCP(t, "127.0.0.1:0")
				cfg := processConfig(seed.Addr().String(), tc.mirror)
				tc.change(&cfg)
				l := listenTCP(t, ":0")
				port := l.Addr().(*net.TCPAddr).Port
				require.NoError(t, l.Close())
				child := launch(t, binary, "test.json", []byte(cfg.String()), port, 15*time.Second, fmt.Sprintf("-debug=%t", debug))
				logs := checkFailure(t, child, seed)
				require.Contains(t, logs, "test.json")
				require.Contains(t, logs, tc.field)
				require.NotContains(t, logs, tc.secret)
				require.NotContains(t, logs, "process-test")
				listenTCP(t, ":"+strconv.Itoa(port))
			})
		}
	}

	for _, tc := range []struct {
		sig           os.Signal
		mirror, debug bool
		path          string
	}{
		{syscall.SIGTERM, false, false, ""},
		{os.Interrupt, false, true, "probe.json"},
		{syscall.SIGTERM, true, true, ""},
		{os.Interrupt, true, false, "probe.conf"},
	} {
		t.Run(fmt.Sprintf("%s/mirror=%t", tc.sig, tc.mirror), func(t *testing.T) {
			seed := listenTCP(t, "127.0.0.1:0")
			cfg := processConfig(seed.Addr().String(), tc.mirror)
			child := launch(t, binary, tc.path, []byte(cfg.String()), 0, 15*time.Second, fmt.Sprintf("-debug=%t", tc.debug))
			// Read the beginning of a real Kafka request and leave it unanswered.
			require.NoError(t, seed.SetDeadline(time.Now().Add(4*time.Second)))
			conn, err := seed.Accept()
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
			_, err = io.ReadFull(conn, make([]byte, 4))
			require.NoError(t, err)

			port := child.metricsPort(t)
			for range 3 {
				require.Zero(t, startupFailures(t, port))
			}
			child.stop(t, tc.sig, port)
			logs := child.log.String()
			path := tc.path
			if path == "" {
				path = "config.yaml"
			}
			require.Contains(t, logs, path)
			require.NotContains(t, logs, "seedBrokers")
			require.NotContains(t, logs, seed.Addr().String())
			require.NotContains(t, logs, cfg.ProducerMonitoringTopic)
			require.NotContains(t, logs, "private-destination")
		})
	}
	t.Run("unreachable seed", func(t *testing.T) {
		seed := listenTCP(t, "127.0.0.1:0")
		addr := seed.Addr().String()
		require.NoError(t, seed.Close())

		const retryBudget = time.Minute + 5*time.Second + 3*time.Second
		deadline := time.Now().Add(retryBudget)
		cfg := processConfig(addr, false)
		child := launch(t, binary, "test.json", []byte(cfg.String()), 0, retryBudget+10*time.Second)
		port := child.metricsPort(t)
		require.Eventually(t, func() bool {
			return strings.Contains(child.log.String(), "failed to reconcile topic - retrying")
		}, time.Until(deadline), 20*time.Millisecond)
		require.Equal(t, 1, startupFailures(t, port))
		require.Eventually(t, func() bool {
			return strings.Count(child.log.String(), "Checking whether to reconcile topic") >= 2
		}, time.Until(deadline), 20*time.Millisecond)
		require.GreaterOrEqual(t, startupFailures(t, port), 1)
		child.stop(t, syscall.SIGTERM, port)
	})
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server")
		var zero T
		return zero
	}
}

// Start a service that observes cancellation but cannot finish cleanup until
// the test ends. HTTP shutdown must make progress independently.
func startServer(t *testing.T, l net.Listener, srv metricsServer) (context.CancelFunc, <-chan struct{}, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	stopped := make(chan struct{})
	release := make(chan struct{})
	result := make(chan error, 1)
	t.Cleanup(func() {
		cancel()
		close(release)
	})
	go func() {
		result <- serve(ctx, l, srv, func(root context.Context) (func(), error) {
			return func() {
				close(started)
				<-root.Done()
				close(stopped)
				<-release
			}, nil
		})
	}()
	await(t, started)
	return cancel, stopped, result
}

var errAccept = errors.New("permanent accept failure")

type failingListener struct {
	net.Listener
	accepted bool
	fail     <-chan struct{}
}

func (l *failingListener) Accept() (net.Conn, error) {
	if !l.accepted {
		l.accepted = true
		return l.Listener.Accept()
	}
	<-l.fail
	return nil, errAccept
}

func acceptFailure(t *testing.T, raceSignal bool) error {
	t.Helper()
	fail := make(chan struct{})
	trigger := sync.OnceFunc(func() { close(fail) })
	t.Cleanup(trigger)
	l := &failingListener{Listener: listenTCP(t, "127.0.0.1:0"), fail: fail}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})}
	if raceSignal {
		// Force the cancellation branch to win while Accept is outstanding.
		srv.RegisterOnShutdown(trigger)
	}
	cancel, stopped, result := startServer(t, l, srv)
	_, err := get("http://" + l.Addr().String())
	require.NoError(t, err)
	if raceSignal {
		cancel()
	} else {
		trigger()
	}
	await(t, stopped)
	err = await(t, result)
	require.ErrorContains(t, err, l.Addr().String())
	return err
}

type drainServer struct {
	*http.Server
	shutdown                  chan context.Context
	expire                    bool
	shutdownCalls, closeCalls int
}

func (srv *drainServer) Shutdown(ctx context.Context) error {
	srv.shutdownCalls++
	srv.shutdown <- ctx
	if srv.expire {
		expired, cancel := context.WithDeadline(ctx, time.Time{})
		defer cancel()
		return srv.Server.Shutdown(expired)
	}
	return srv.Server.Shutdown(ctx)
}

func (srv *drainServer) Close() error {
	srv.closeCalls++
	return srv.Server.Close()
}

func testDrain(t *testing.T, expire bool) {
	l := listenTCP(t, "127.0.0.1:0")
	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
			_, _ = io.WriteString(w, "finished")
		case <-r.Context().Done():
		}
	})
	srv := &drainServer{
		Server:   &http.Server{Handler: handler},
		shutdown: make(chan context.Context, 1),
		expire:   expire,
	}
	cancel, stopped, result := startServer(t, l, srv)
	type response struct {
		body string
		err  error
	}
	request := make(chan response, 1)
	go func() {
		body, err := get("http://" + l.Addr().String())
		request <- response{body, err}
	}()
	await(t, entered)
	initiated := time.Now()
	cancel()
	shutdown := await(t, srv.shutdown)
	await(t, stopped)
	deadline, ok := shutdown.Deadline()
	require.True(t, ok)
	require.WithinDuration(t, initiated.Add(5*time.Second), deadline, 500*time.Millisecond)
	if expire {
		require.ErrorIs(t, await(t, result), context.DeadlineExceeded)
		require.Equal(t, 1, srv.closeCalls)
		require.Error(t, await(t, request).err)
	} else {
		require.NoError(t, shutdown.Err())
		unblock()
		resp := await(t, request)
		require.NoError(t, resp.err)
		require.Equal(t, "finished", resp.body)
		require.NoError(t, await(t, result)) // Serve returned http.ErrServerClosed.
		require.Zero(t, srv.closeCalls)
	}
	require.Equal(t, 1, srv.shutdownCalls)
}

func TestServeLifecycle(t *testing.T) {
	const helper = "KMON_TEST_ACCEPT_FAILURE"
	if os.Getenv(helper) == "1" {
		exitOnError(acceptFailure(t, false))
		return
	}
	t.Run("bind before construction", func(t *testing.T) {
		l := listenTCP(t, ":0")
		addr := fmt.Sprintf(":%d", l.Addr().(*net.TCPAddr).Port)
		calls := 0
		factory := func(context.Context) (func(), error) {
			calls++
			return nil, errors.New("unexpected construction")
		}
		err := listenAndRun(context.Background(), addr, &http.Server{}, factory)
		require.ErrorIs(t, err, syscall.EADDRINUSE)
		require.ErrorContains(t, err, addr)
		require.Zero(t, calls)
	})
	t.Run("constructor failure releases listener", func(t *testing.T) {
		l := listenTCP(t, "127.0.0.1:0")
		failure := errors.New("constructor failed")
		err := serve(context.Background(), l, &http.Server{}, func(context.Context) (func(), error) {
			return nil, failure
		})
		require.ErrorIs(t, err, failure)
		listenTCP(t, l.Addr().String())
	})
	t.Run("cancel before construction", func(t *testing.T) {
		l := listenTCP(t, "127.0.0.1:0")
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := serve(ctx, l, &http.Server{}, func(context.Context) (func(), error) {
			return nil, errors.New("unexpected construction")
		})
		require.NoError(t, err)
		listenTCP(t, l.Addr().String())
	})
	t.Run("cancel during construction", func(t *testing.T) {
		l := listenTCP(t, "127.0.0.1:0")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var starts []error
		err := serve(ctx, l, &http.Server{}, func(root context.Context) (func(), error) {
			cancel()
			return func() { starts = append(starts, root.Err()) }, nil
		})
		require.NoError(t, err)
		require.Equal(t, []error{context.Canceled}, starts)
		listenTCP(t, l.Addr().String())
	})
	t.Run("accept failure", func(t *testing.T) {
		require.ErrorIs(t, acceptFailure(t, false), errAccept)
	})
	t.Run("accept failure races signal", func(t *testing.T) {
		require.ErrorIs(t, acceptFailure(t, true), errAccept)
	})
	t.Run("accept failure exit status", func(t *testing.T) {
		binary, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "-test.run=^TestServeLifecycle$")
		cmd.Dir = t.TempDir()
		cmd.Env = append(os.Environ(), helper+"=1")
		output, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, "%s", output)
		require.Equal(t, 1, exit.ExitCode(), "%s", output)
		require.Contains(t, string(output), "kmon failed")
		require.Contains(t, string(output), errAccept.Error())
	})
	t.Run("graceful shutdown", func(t *testing.T) { testDrain(t, false) })
	t.Run("forced close on expiry", func(t *testing.T) { testDrain(t, true) })
}
