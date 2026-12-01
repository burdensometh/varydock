package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

const usage = `VaryDock v1

Usage:
  varydock serve    -origin http://127.0.0.1:9000 -cache-dir ./var
  varydock inspect  -cache-dir ./var
  varydock inventory -cache-dir ./var
  varydock audit    -cache-dir ./var
  varydock checkpoint -cache-dir ./var -out ./saved
  varydock diff -from ./saved -to ./var
  varydock report   -cache-dir ./var
  varydock replay   -cache-dir ./var
  varydock collect  -cache-dir ./var
  varydock archive  -cache-dir ./var -out ./deliveries
  varydock archive-list   -archive ./deliveries
  varydock archive-verify -archive ./deliveries
  varydock version

Use -h after a command to see its flags.
`

type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }
func (e *exitError) Unwrap() error { return e.err }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "varydock:", err)
		var exit *exitError
		if errors.As(err, &exit) {
			os.Exit(exit.code)
		}
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, diagnostic io.Writer) error {
	if len(args) == 0 {
		_, err := io.WriteString(out, usage)
		return err
	}
	command, flags := args[0], args[1:]
	switch command {
	case "-h", "--help", "help":
		_, err := io.WriteString(out, usage)
		return err
	case "version":
		if len(flags) != 0 {
			return &exitError{2, errors.New("version accepts no arguments")}
		}
		return writeJSON(out, map[string]int{"cache": 1, "journal": 1})
	case "serve":
		return serveCommand(ctx, flags, out, diagnostic)
	case "inspect":
		return inspectCommand(flags, out, diagnostic)
	case "inventory":
		return inventoryCommand(flags, out, diagnostic)
	case "checkpoint":
		return checkpointCommand(ctx, flags, out, diagnostic)
	case "diff":
		return diffCommand(flags, out, diagnostic)
	case "audit":
		return auditCommand(flags, out, diagnostic)
	case "report":
		return reportCommand(flags, out, diagnostic)
	case "replay":
		return replayCommand(flags, out, diagnostic)
	case "collect":
		return collectCommand(flags, out, diagnostic)
	case "archive":
		return archiveCommand(ctx, flags, out, diagnostic)
	case "archive-list":
		return archiveListCommand(flags, out, diagnostic)
	case "archive-verify":
		return archiveVerifyCommand(flags, out, diagnostic)
	default:
		return &exitError{2, fmt.Errorf("unknown command %q", command)}
	}
}
