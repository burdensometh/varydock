package main

import (
	"context"
	"errors"
	"io"
	"time"

	"varydock/observe"
	"varydock/store"
)

func inventoryCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("inventory", diagnostic)
	root := flags.String("cache-dir", "", "cache directory")
	at := flags.String("at", "", "evaluate age at this RFC3339 timestamp")
	target := flags.String("target", "", "select exact origin-form target")
	origin := flags.String("origin", "", "select exact origin URL")
	disk := flags.Bool("disk", false, "include physical space estimate for the whole cache")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := requireRoot(*root); err != nil {
		return err
	}
	now := time.Now().UTC()
	if *at != "" {
		var err error
		now, err = time.Parse(time.RFC3339, *at)
		if err != nil {
			return &exitError{2, err}
		}
	}
	reader, err := store.Inspect(*root)
	if err != nil {
		return err
	}
	inventory, err := reader.Inventory(store.InventoryFilter{Origin: *origin, Target: *target}, now)
	if err != nil {
		return err
	}
	if !*disk {
		return writeJSON(out, inventory)
	}
	estimate, err := reader.Estimate()
	if err != nil {
		return err
	}
	return writeJSON(out, struct {
		Inventory store.Inventory    `json:"inventory"`
		Disk      store.DiskEstimate `json:"disk"`
	}{inventory, estimate})
}

func diffCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("diff", diagnostic)
	from := flags.String("from", "", "earlier v1 cache directory")
	to := flags.String("to", "", "later v1 cache directory")
	target := flags.String("target", "", "select exact origin-form target")
	origin := flags.String("origin", "", "select exact origin URL")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if *from == "" || *to == "" {
		return &exitError{2, errors.New("both from and to are required")}
	}
	a, err := store.Inspect(*from)
	if err != nil {
		return err
	}
	b, err := store.Inspect(*to)
	if err != nil {
		return err
	}
	result, err := store.Compare(a, b, store.InventoryFilter{Origin: *origin, Target: *target})
	if err != nil {
		return err
	}
	return writeJSON(out, result)
}

func migrateCommand(ctx context.Context, args []string, out, diagnostic io.Writer) error {
	flags := newFlags("migrate", diagnostic)
	root := flags.String("cache-dir", "", "cache directory with v1 manifests to convert")
	target := flags.String("target", "", "select exact origin-form target")
	origin := flags.String("origin", "", "select exact origin URL")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := requireRoot(*root); err != nil {
		return err
	}
	cache, err := store.Open(store.Config{Root: *root})
	if err != nil {
		return err
	}
	defer func() { _ = cache.Close() }()
	if *target != "" || *origin != "" {
		inventory, err := cache.Inventory(store.InventoryFilter{Origin: *origin, Target: *target}, time.Now().UTC())
		if err != nil {
			return err
		}
		if len(inventory.Resources) != 1 {
			return &exitError{2, errors.New("migration target does not identify one resource")}
		}
		receipt, err := cache.Migrate(ctx, inventory.Resources[0].Resource)
		if err != nil {
			return err
		}
		return writeJSON(out, map[string]any{"migrated": []store.Resource{inventory.Resources[0].Resource}, "receipt": receipt})
	}
	migrated, problems, err := cache.MigrateAll(ctx)
	if writeErr := writeJSON(out, map[string]any{"migrated": migrated, "issues": problems}); writeErr != nil {
		return errors.Join(err, writeErr)
	}
	return err
}

func checkpointCommand(ctx context.Context, args []string, out, diagnostic io.Writer) error {
	flags := newFlags("checkpoint", diagnostic)
	root := flags.String("cache-dir", "", "source v1 cache directory with its writer stopped")
	target := flags.String("out", "", "new destination directory")
	retained := flags.Bool("retained", false, "also copy physical objects no longer active")
	noJournal := flags.Bool("without-journal", false, "exclude the event journal")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := requireRoot(*root); err != nil {
		return err
	}
	if *target == "" {
		return &exitError{2, errors.New("out is required")}
	}
	var result struct {
		Store   store.Checkpoint           `json:"store"`
		Journal *observe.JournalCheckpoint `json:"journal,omitempty"`
	}
	settings := store.CheckpointOptions{Source: *root, Destination: *target, Retained: *retained}
	if !*noJournal {
		settings.Extra = func(ctx context.Context, stage string) error {
			journal, err := observe.CopyJournal(ctx, *root, stage)
			if err == nil {
				result.Journal = &journal
			}
			return err
		}
	}
	var err error
	result.Store, err = store.FreezeV1(ctx, settings)
	return errors.Join(err, writeJSON(out, result))
}
