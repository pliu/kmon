package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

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

func launch(t *testing.T, binary string, seed string, port int, timeout time.Duration) *childProcess {
	t.Helper()
	dir := t.TempDir()
	cfg := fmt.Sprintf(`{"producerKafkaConfig":{"seedBrokers":[%q]},"producerMonitoringTopic":"process-test"}`, seed)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "test.json"), []byte(cfg), 0600))

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	cmd := exec.CommandContext(ctx, binary, "-config.path", "test.json", "-metrics.port", strconv.Itoa(port))
	child := &childProcess{cmd: cmd, done: make(chan struct{})}
	cmd.Dir = dir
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

func get(url string) (string, error) {
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return string(body), err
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
	body, err := get("http://127.0.0.1:" + port + "/metrics")
	require.NoError(t, err)
	require.Contains(t, body, "go_goroutines ")
	var samples []string
	var failures int
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "kmon_") {
			samples = append(samples, line)
		}
		if value, ok := strings.CutPrefix(line, "kmon_reconciliation_failures_total "); ok {
			failures, err = strconv.Atoi(value)
			require.NoError(t, err)
		}
	}
	require.ElementsMatch(t, []string{
		"kmon_monitor_present 0",
		"kmon_last_successful_reconciliation_timestamp_seconds 0",
		"kmon_reconciliation_failures_total " + strconv.Itoa(failures),
	}, samples)
	return failures
}

func TestProcess(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "kmon")
	build := exec.Command("go", "build", "-o", binary, ".")
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)

	checkBindFailure := func(t *testing.T, port int, cause string) {
		t.Helper()
		seed := listenTCP(t, "127.0.0.1:0")
		child := launch(t, binary, seed.Addr().String(), port, 15*time.Second)
		var exit *exec.ExitError
		require.ErrorAs(t, child.wait(t, 3*time.Second), &exit)
		require.Positive(t, exit.ExitCode())
		logs := child.log.String()
		require.Contains(t, logs, fmt.Sprintf(":%d", port))
		require.Contains(t, logs, cause)
		for _, msg := range []string{"Starting Prometheus", "kmon started", "reconcile topic", "Starting monitor instance"} {
			require.NotContains(t, logs, msg)
		}
		require.Zero(t, seedConnections(t, seed))
	}
	t.Run("collision", func(t *testing.T) {
		held := listenTCP(t, ":0")
		checkBindFailure(t, held.Addr().(*net.TCPAddr).Port, syscall.EADDRINUSE.Error())
	})
	t.Run("invalid port", func(t *testing.T) {
		checkBindFailure(t, 70000, "invalid port")
	})

	for _, sig := range []os.Signal{syscall.SIGTERM, os.Interrupt} {
		t.Run(sig.String(), func(t *testing.T) {
			seed := listenTCP(t, "127.0.0.1:0")
			child := launch(t, binary, seed.Addr().String(), 0, 15*time.Second)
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
			child.stop(t, sig, port)
		})
	}
	t.Run("unreachable seed", func(t *testing.T) {
		seed := listenTCP(t, "127.0.0.1:0")
		addr := seed.Addr().String()
		require.NoError(t, seed.Close())

		const retryBudget = time.Minute + 5*time.Second + 3*time.Second
		deadline := time.Now().Add(retryBudget)
		child := launch(t, binary, addr, 0, retryBudget+10*time.Second)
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
