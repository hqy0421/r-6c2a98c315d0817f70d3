package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"metricferry/api"
	"metricferry/service"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: metricferry serve|inspect|repair-log [options]")
	}
	switch args[0] {
	case "serve":
		return serve(args[1:])
	case "inspect":
		return inspect(args[1:])
	case "repair-log":
		return repairLog(args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	dataDir := fs.String("data-dir", "./var/metricferry", "persistent data directory")
	listen := fs.String("listen", "127.0.0.1:9187", "HTTP listen address")
	faults := fs.Bool("enable-faults", false, "enable validation-only fault endpoint")
	if err := fs.Parse(args); err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	svc, err := service.Open(service.DefaultConfig(*dataDir))
	if err != nil {
		return err
	}
	defer svc.Close()
	apiServer := api.NewServer(svc, logger)
	if *faults {
		apiServer.Mux.HandleFunc("POST /v1/faults/{point}", apiServer.FaultHandler())
	}
	server := &http.Server{Addr: *listen, Handler: apiServer.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errCh := make(chan error, 1)
	go func() { errCh <- server.ListenAndServe() }()
	logger.Info("metricferry started", "listen", *listen, "data_dir", *dataDir, "faults", *faults)
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = svc.Checkpoint()
		return server.Shutdown(shutdown)
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
