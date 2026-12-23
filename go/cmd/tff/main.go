package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"trade/shadow/internal/catalyst"
	"trade/shadow/internal/cli"
	"trade/shadow/internal/contextfeed"
	"trade/shadow/internal/events"
	"trade/shadow/internal/live"
	"trade/shadow/internal/macro"
	"trade/shadow/internal/store"
)

func main() {
	if err := run(); err != nil {
		emitError(commandError(commandFromArgs(os.Args), err))
		os.Exit(1)
	}
}

func normalizeArgs(args []string) []string {
	if len(args) < 2 {
		return args
	}
	parts := strings.Fields(args[1])
	if len(parts) <= 1 {
		return args
	}
	out := make([]string, 0, len(parts)+len(args)-1)
	out = append(out, args[0])
	out = append(out, parts...)
	out = append(out, args[2:]...)
	return out
}

func commandFromArgs(args []string) string {
	args = normalizeArgs(args)
	if len(args) < 2 {
		return ""
	}
	if args[1] == "help" && len(args) > 2 {
		return args[2]
	}
	return args[1]
}

func runtimeDir() string {
	if value := strings.TrimSpace(os.Getenv("TFF_DATA_DIR")); value != "" {
		return value
	}
	return ".tff"
}

func databasePath(dir string) string {
	return filepath.Join(dir, "market.db")
}

func run() error {
	args := normalizeArgs(os.Args)
	if len(args) < 2 || args[1] == "schema" {
		return emitSchema("")
	}
	if args[1] == "help" {
		command := ""
		if len(args) > 2 {
			command = args[2]
		}
		return emitSchema(command)
	}
	dir := runtimeDir()
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	command, rest := args[1], args[2:]
	for _, item := range rest {
		if item == "-h" || item == "--help" {
			return emitSchema(command)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch command {
	case "patrol":
		if len(rest) != 0 {
			return wrapUsage(command, "patrol does not accept arguments")
		}
		return patrol(ctx, databasePath(dir))
	case "rule", "webhook", "events":
		return events.Command(ctx, dir, command, rest)
	case "daemon":
		return runDaemon(ctx, dir, rest)
	}
	index := slices.IndexFunc(schemas, func(item commandSchema) bool { return item.Command == command })
	if index < 0 {
		return cliError{err: errors.New("unknown command"), code: "unknown_command", suggestions: suggestions(command), usage: "tff schema"}
	}
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var symbol, bar, resource string
	limit := 20
	for _, option := range schemas[index].Flags {
		for _, name := range []string{option.Name, option.Alias} {
			if name == "" {
				continue
			}
			switch option.Name {
			case "limit":
				flags.IntVar(&limit, name, option.Default.(int), "maximum records")
			case "bar":
				flags.StringVar(&bar, name, option.Default.(string), "bar")
			case "symbol":
				flags.StringVar(&symbol, name, "", "symbol")
			case "resource":
				flags.StringVar(&resource, name, "", "public REST resource")
			}
		}
	}
	if err := flags.Parse(cli.Interspersed(rest, map[string]bool{})); err != nil {
		return err
	}
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if symbol != "" && !strings.Contains(symbol, "-") {
		symbol += "-USDT-SWAP"
	}
	if limit < 1 || limit > 100000 || flags.NArg() != 0 {
		return wrapUsage(command, "invalid limit or positional arguments")
	}
	if symbol == "" && slices.ContainsFunc(schemas[index].Flags, func(option schemaFlag) bool { return option.Name == "symbol" && option.Required }) {
		return wrapUsage(command, "this command requires --symbol")
	}
	if command == "sync" {
		db, err := store.Open(databasePath(dir))
		if err != nil {
			return err
		}
		defer db.Close()
		return live.Sync(ctx, db, dir, symbol, bar, limit)
	}
	db, err := sql.Open("sqlite", "file:"+databasePath(dir)+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if command == "macro" {
		result, err := macro.Snapshot(ctx, tx, time.Now(), macro.Options{})
		if err != nil {
			return err
		}
		return emitJSON(result)
	}
	if command == "catalysts" {
		return catalyst.Show(tx, symbol, limit)
	}
	if command == "spot" || command == "news" || command == "scan" {
		return contextfeed.AgentShow(tx, command, limit)
	}
	if command == "samples" && resource != "" {
		return live.Samples(tx, symbol, resource, limit)
	}
	if slices.Contains([]string{"market", "depth", "top", "movers", "connections", "journal", "samples", "buzz", "doctor", "intel"}, command) {
		return live.AgentRead(tx, command, symbol, bar, limit)
	}
	return errors.New("unsupported command")
}

func runDaemon(ctx context.Context, dir string, rest []string) error {
	flags := flag.NewFlagSet("daemon", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	duration := flags.Duration("duration", 0, "stop after duration")
	initOnly := flags.Bool("init-only", false, "initialize the database without connecting to feeds")
	if err := flags.Parse(rest); err != nil || flags.NArg() != 0 || *duration < 0 || *initOnly && *duration != 0 {
		return errors.New("invalid daemon arguments")
	}
	lock, err := os.OpenFile(filepath.Join(dir, "daemon.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return errors.New("daemon already running")
	}
	db, err := store.Open(databasePath(dir))
	if err != nil {
		return err
	}
	defer db.Close()
	if *initOnly {
		return live.InitSchema(ctx, db)
	}
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	return live.Daemon(ctx, db, dir)
}
