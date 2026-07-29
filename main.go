package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Sahas-out/mini-redis/internal/server"
)

func main() {
	addr := flag.String("addr", ":6379", "host:port to listen on")
	flag.Parse()

	// The first SIGINT/SIGTERM cancels ctx and starts a graceful shutdown; a
	// second one is left to the default handler, so an impatient Ctrl-C still
	// kills the process.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := server.New(*addr).Run(ctx); err != nil {
		slog.Error("server failed", "err", err)
		os.Exit(1)
	}
}
