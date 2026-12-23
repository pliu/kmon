package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/phuslu/log"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/pliu/kmon/pkg/config"
	"github.com/pliu/kmon/pkg/kmon"
)

var (
	debug       = flag.Bool("debug", false, "Enable debug logging")
	metricsPort = flag.Int("metrics.port", 2112, "Port for the Prometheus metrics server")
	configPath  = flag.String("config.path", "config.yaml", "Path to a JSON configuration file (one object, regardless of extension)")
)

func main() {
	flag.Parse()

	log.DefaultLogger = log.Logger{
		Caller:     1,
		TimeFormat: "2006-01-02 15:04:05",
	}

	if *debug {
		log.DefaultLogger.Level = log.DebugLevel
		log.Debug().Msg("Debug logging enabled")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, *configPath, *metricsPort)
	stop()
	exitOnError(err)
	log.Info().Msg("kmon stopped")
}

func exitOnError(err error) {
	if err != nil {
		log.Error().Err(err).Msg("kmon failed")
		os.Exit(1)
	}
}

func run(ctx context.Context, path string, port int) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("failed to read config file: %w", err)
	}
	cfg, err := config.GetKMonConfigFromBytes(&data)
	if err != nil {
		return fmt.Errorf("failed to parse config file: %w", err)
	}
	log.Info().Msgf("Using config from %s", path)

	srv := &http.Server{}
	return listenAndRun(ctx, fmt.Sprintf(":%d", port), srv, func(root context.Context) (func(), error) {
		k, err := kmon.NewKMonFromConfig(cfg, root)
		if err != nil {
			return nil, err
		}
		srv.Handler = monitoringMux(k.Ready)
		return k.Start, nil
	})
}

func monitoringMux(ready func() bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprint(w, "ok")
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if !ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, "not ready")
			return
		}
		fmt.Fprint(w, "ready")
	})
	return mux
}

type serviceFactory func(context.Context) (start func(), err error)

type metricsServer interface {
	Serve(net.Listener) error
	Shutdown(context.Context) error
	Close() error
}

func listenAndRun(ctx context.Context, addr string, srv metricsServer, newService serviceFactory) error {
	if ctx.Err() != nil {
		return nil
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to bind metrics server on %s: %w", addr, err)
	}
	return serve(ctx, listener, srv, newService)
}

// During shutdown net/http can replace a permanent Accept error with
// ErrServerClosed. Keep the last error on the serving goroutine until Serve returns.
type metricsListener struct {
	net.Listener
	acceptErr error
}

func (l *metricsListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	l.acceptErr = err
	return conn, err
}

func serve(parent context.Context, listener net.Listener, srv metricsServer, newService serviceFactory) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	if ctx.Err() != nil {
		return listener.Close()
	}
	start, err := newService(ctx)
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("failed to create monitor instance: %w", err)
	}
	if ctx.Err() != nil {
		err := listener.Close()
		// The manager owns the admin. Start on the cancelled root only to close it.
		start()
		return err
	}

	addr := listener.Addr().String()
	served := make(chan error, 1)
	go func() {
		l := &metricsListener{Listener: listener}
		err := srv.Serve(l)
		if err == http.ErrServerClosed && l.acceptErr != nil && !errors.Is(l.acceptErr, net.ErrClosed) {
			err = l.acceptErr
		}
		served <- err
	}()
	log.Info().Msgf("Starting Prometheus metrics server on %s", addr)
	go start()
	log.Info().Msg("kmon started")

	var serveErr error
	select {
	case serveErr = <-served:
	case <-ctx.Done():
	}
	cancel()

	log.Info().Msg("Shutting down server...")
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	shutdownErr := srv.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = srv.Close()
		shutdownErr = fmt.Errorf("Server shutdown failed: %w", shutdownErr)
	}
	// Serve always returns a non-nil error. Only a shutdown we initiated
	// can make ErrServerClosed a normal result.
	if serveErr == nil {
		serveErr = <-served
		if serveErr == http.ErrServerClosed {
			serveErr = nil
		}
	}
	if serveErr != nil {
		serveErr = fmt.Errorf("Prometheus metrics server on %s failed: %w", addr, serveErr)
	}
	return errors.Join(serveErr, shutdownErr)
}
