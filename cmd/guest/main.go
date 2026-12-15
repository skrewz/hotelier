package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"hotelier/pkg/config"
	"hotelier/pkg/guest"
	"hotelier/pkg/jail"
)

// reloadableGuestConfig wraps LoadGuestConfig for the config watcher.
func reloadableGuestConfig(path string) (interface{}, error) {
	return config.LoadGuestConfig(path)
}

func main() {
	configPath := flag.String("config", "config/guest.yaml", "path to guest configuration file")
	debug := flag.Bool("debug", false, "enable RPC debug logging to stdout")
	// jailChild, when set, runs this process as the in-namespace jail
	// child (re-exec'd by the pi client under unshare): the remaining
	// command-line arguments (after "--") are the command to exec inside
	// the jail. It is handled before the config load — the child has no
	// business reading the guest config.
	jailChild := flag.String("jail-child", "", "internal: run as the jail child (re-exec under unshare)")
	flag.Parse()

	if *jailChild != "" {
		os.Exit(jail.RunChildMain(*jailChild))
	}

	// Allow DEBUG env var to override the flag.
	if os.Getenv("DEBUG") == "1" {
		*debug = true
	}

	// Namespace isolation is unavoidable (issue #51): every task runs
	// inside its own user/mount/pid namespace jail, so the guest process
	// must be able to create unprivileged user namespaces. Fail fast at
	// startup rather than on the first task. No capabilities are needed —
	// the kernel's unprivileged user namespace support is the only
	// requirement.
	if ok, reason := jail.CanJail(); !ok {
		log.Fatalf("namespace isolation is required (issue #51) but unprivileged user namespaces are unavailable: %s", reason)
	}

	// Load configuration
	cfg, err := config.LoadGuestConfig(*configPath)
	if err != nil {
		if os.IsNotExist(err) {
			log.Printf("config file not found, using defaults")
			cfg = config.DefaultGuestConfig()
		} else {
			log.Fatalf("failed to load config: %v", err)
		}
	}

	// Create the PI handler — the only execution mode for this guest
	handler, cleanup := createPIHandler(cfg, *debug)

	// Create guest
	g := guest.New(cfg, handler)

	// Set up config file watcher for hot-reload
	configCh := make(chan interface{}, 1)
	watcher, err := config.NewConfigWatcher(*configPath, log.Default(), reloadableGuestConfig)
	if err != nil {
		log.Printf("failed to create config watcher: %v (config changes will not be auto-reloaded)", err)
	} else {
		go watcher.Run(configCh)
		log.Printf("config watcher active: %s", *configPath)
		defer watcher.Close()
	}

	// Handle graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		if err := g.Start(); err != nil {
			log.Fatalf("guest error: %v", err)
		}
	}()

	log.Println("guest started")

	// Wait for shutdown signal or config reload
	for {
		select {
		case cfg := <-configCh:
			// Apply the reloaded config directly from the watcher.
			if newCfg, ok := cfg.(config.GuestConfig); ok {
				g.Reload(newCfg)
			} else {
				log.Printf("failed to cast reloaded config to GuestConfig")
			}
		case <-sigCh:
			goto shutdown
		}
	}

shutdown:
	log.Println("shutting down guest...")

	// Signal the guest before tearing down the pi handler: an in-flight
	// task must observe the stop so it does not report a spurious failure
	// (the pi subprocess is killed before it can emit agent_settled). The
	// server re-queues the task when the connection drops. See issue #184.
	g.Stop()

	// Clean up handler resources (pi subprocess)
	cleanup()

	log.Println("guest stopped")
}

func createPIHandler(cfg config.GuestConfig, debug bool) (guest.Handler, func()) {
	workDir := cfg.WorkingDir
	if workDir == "" {
		workDir = "/tmp/hotelier"
	}

	h := guest.NewPIHandlerDebug(workDir, "", "", "", debug)
	// The jail's home copy set comes from the guest config (issue #201);
	// an empty set keeps the jail's built-in default set.
	h.SetHomeCopies(cfg.HomeCopies)
	// The guest's advertised capabilities also come from the config: they
	// decide the jail's uid map shape (issue #306).
	h.SetTags(cfg.Tags)
	// The nudge ceiling for runs that settle without report_done (issue
	// #313); the config default is 5, 0 disables nudging.
	h.SetMaxTaskNudges(cfg.MaxTaskNudges)
	if err := h.Start(context.Background()); err != nil {
		log.Fatalf("failed to start pi handler: %v", err)
	}

	handler := func(ctx context.Context, task guest.TaskAssignment, sendLog guest.LogCallback) (*guest.TaskResult, error) {
		return h.ExecuteTask(ctx, task, sendLog)
	}

	cleanup := func() {
		log.Println("stopping pi handler...")
		h.Stop(context.Background())
		log.Println("pi handler stopped")
	}

	return handler, cleanup
}
