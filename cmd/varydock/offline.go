package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"varydock/observe"
	"varydock/store"
)

func newFlags(command string, diagnostic io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(diagnostic)
	return flags
}

func parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	return nil
}

func flagResult(err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return &exitError{2, err}
}

func writeJSON(out io.Writer, value any) error {
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func requireRoot(root string) error {
	if root == "" {
		return &exitError{2, errors.New("cache-dir is required")}
	}
	return nil
}

func inspectCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("inspect", diagnostic)
	root := flags.String("cache-dir", "", "cache directory")
	filter := flags.String("target", "", "filter to an exact origin-form request target")
	withObjects := flags.Bool("objects", false, "include physical object inventory")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := requireRoot(*root); err != nil {
		return err
	}
	reader, err := store.Inspect(*root)
	if err != nil {
		return err
	}
	all, err := reader.Manifests()
	if err != nil {
		return err
	}
	type listing struct {
		Version   int              `json:"version"`
		Manifests []store.Manifest `json:"manifests"`
		Objects   *[]store.Object  `json:"objects,omitempty"`
	}
	result := listing{Version: store.FormatVersion, Manifests: []store.Manifest{}}
	for _, m := range all {
		if *filter == "" || m.Resource.Target == *filter {
			result.Manifests = append(result.Manifests, m)
		}
	}
	if *withObjects {
		objects, err := reader.Objects()
		if err != nil {
			return err
		}
		if objects == nil {
			objects = []store.Object{}
		}
		result.Objects = &objects
	}
	return writeJSON(out, result)
}

func auditCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("audit", diagnostic)
	root := flags.String("cache-dir", "", "cache directory")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := requireRoot(*root); err != nil {
		return err
	}
	result, err := observe.Reconcile(*root)
	if writeErr := writeJSON(out, result); writeErr != nil {
		return errors.Join(err, writeErr)
	}
	if err != nil {
		return err
	}
	if len(result.Issues) != 0 {
		return &exitError{3, fmt.Errorf("%d audit issues", len(result.Issues))}
	}
	return nil
}

type journalFlags struct {
	root   string
	file   string
	filter observe.Filter
}

func (j *journalFlags) register(flags *flag.FlagSet) {
	flags.StringVar(&j.root, "cache-dir", "", "cache directory")
	flags.StringVar(&j.file, "journal", "", "path to v1 JSONL journal")
	flags.StringVar(&j.filter.Origin, "origin", "", "filter to an exact origin URL")
	flags.StringVar(&j.filter.Target, "target", "", "filter to an exact origin-form request target")
}

func (j journalFlags) path() (string, error) {
	if j.root != "" && j.file != "" {
		return "", &exitError{2, errors.New("choose exactly one of cache-dir and journal")}
	}
	if j.file != "" {
		return j.file, nil
	}
	if err := requireRoot(j.root); err != nil {
		return "", err
	}
	return observe.JournalPath(j.root), nil
}

func reportCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("report", diagnostic)
	var j journalFlags
	j.register(flags)
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	path, err := j.path()
	if err != nil {
		return err
	}
	result, err := observe.ReadReport(path, j.filter)
	if err != nil {
		return err
	}
	return writeJSON(out, result)
}

func replayCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("replay", diagnostic)
	var j journalFlags
	j.register(flags)
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	path, err := j.path()
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	return observe.Replay(path, j.filter, func(explanation observe.Explanation) error {
		return encoder.Encode(explanation)
	})
}

func collectCommand(args []string, out, diagnostic io.Writer) (err error) {
	flags := newFlags("collect", diagnostic)
	root := flags.String("cache-dir", "", "cache directory")
	apply := flags.Bool("apply", false, "remove unreachable body files")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := requireRoot(*root); err != nil {
		return err
	}
	info, err := os.Stat(*root)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("cache directory must be a directory")
	}
	cache, err := store.Open(store.Config{Root: *root})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cache.Close()) }()
	result, err := cache.Collect(*apply)
	return errors.Join(err, writeJSON(out, result))
}

func migrateCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("migrate", diagnostic)
	root := flags.String("cache-dir", "", "cache directory with its writer stopped")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := requireRoot(*root); err != nil {
		return err
	}
	// The migration takes a shared writer lock and performs its own atomic
	// per-manifest replacement, so it runs entirely offline against the disk.
	report, err := store.MigrateIdentityEncoding(*root)
	return errors.Join(writeJSON(out, report), err)
}
