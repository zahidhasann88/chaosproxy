// Command chaosproxy is a TCP proxy for testing how applications cope with
// network failures.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/zahidhasann88/chaosproxy/internal/admin"
	"github.com/zahidhasann88/chaosproxy/internal/config"
	"github.com/zahidhasann88/chaosproxy/internal/proxy"
)

func main() {
	configPath := flag.String("config", "chaosproxy.json", "path to the JSON config file")
	grace := flag.Duration("grace", 5*time.Second, "how long shutdown waits for open connections")
	verbose := flag.Bool("v", false, "log every connection and the faults it gets")
	seed := rand.Uint64()
	flag.Func("seed", "number that makes fault decisions repeatable (default random)", func(s string) (err error) {
		seed, err = strconv.ParseUint(s, 10, 64)
		return err
	})
	flag.Parse()

	if err := run(*configPath, seed, *grace, *verbose); err != nil {
		fmt.Fprintln(os.Stderr, "chaosproxy:", err)
		os.Exit(1)
	}
}

func run(configPath string, seed uint64, grace time.Duration, verbose bool) error {
	level := slog.LevelInfo
	if verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	p, err := proxy.Start(cfg.Routes, seed, log)
	if err != nil {
		return err
	}
	log.Info("fault decisions", "seed", seed) // to repeat a run that had none set

	srv := &http.Server{Handler: admin.Handler(p), ReadHeaderTimeout: 5 * time.Second}
	if cfg.Admin != "" {
		ln, err := admin.Listen(cfg.Admin)
		if err != nil {
			return err
		}
		log.Info("admin API", "listen", ln.Addr().String())
		go func() {
			if err := srv.Serve(ln); err != http.ErrServerClosed {
				log.Error("admin API stopped", "err", err)
			}
		}()
	}
	<-sigCtx.Done()
	stop() // restore the default handler, so a second Ctrl-C exits at once

	log.Info("shutting down", "grace", grace)
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	srv.Shutdown(ctx)
	if err := p.Shutdown(ctx); err != nil {
		log.Warn("grace period ended; reset remaining connections")
	}
	return nil
}
