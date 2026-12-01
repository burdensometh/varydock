package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"varydock/archive"
)

func archiveCommand(ctx context.Context, args []string, out, diagnostic io.Writer) error {
	flags := newFlags("archive", diagnostic)
	root := flags.String("cache-dir", "", "source v1 cache directory")
	destination := flags.String("out", "", "portable archive directory (created or resumed)")
	origin := flags.String("origin", "", "restrict to one exact origin URL")
	target := flags.String("target", "", "restrict to one exact origin-form target")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := requireRoot(*root); err != nil {
		return err
	}
	if *destination == "" {
		return &exitError{2, errors.New("out is required")}
	}
	summary, err := archive.Export(ctx, archive.ExportOptions{
		SourceRoot: *root, Destination: *destination, Origin: *origin, Target: *target,
	})
	if writeErr := writeJSON(out, summary); writeErr != nil {
		return errors.Join(err, writeErr)
	}
	return err
}

func archiveListCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("archive-list", diagnostic)
	root := flags.String("archive", "", "portable archive directory")
	sequence := flags.Uint64("sequence", 0, "show one delivery by request sequence")
	withBody := flags.Bool("body", false, "include the verified body bytes for one delivery (base64)")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if *root == "" {
		return &exitError{2, errors.New("archive is required")}
	}
	archived, err := archive.Open(*root)
	if err != nil {
		return err
	}
	if *sequence != 0 {
		return writeOneDelivery(out, archived, *sequence, *withBody)
	}
	type row struct {
		Sequence   uint64 `json:"sequence"`
		Method     string `json:"method"`
		Target     string `json:"target"`
		Status     int    `json:"status"`
		Outcome    string `json:"outcome"`
		Bodyless   bool   `json:"bodyless"`
		Generation uint64 `json:"generation"`
	}
	rows := make([]row, 0)
	for _, seq := range archived.Sequences() {
		delivery, err := archived.Delivery(seq)
		if err != nil {
			return err
		}
		rows = append(rows, row{
			Sequence: delivery.Sequence, Method: delivery.Method, Target: delivery.Resource.Target,
			Status: delivery.Status, Outcome: string(delivery.Outcome), Bodyless: delivery.Body == nil,
			Generation: delivery.Generation,
		})
	}
	return writeJSON(out, struct {
		Version      int                    `json:"version"`
		Meta         archive.Meta           `json:"meta"`
		Deliveries   []row                  `json:"deliveries"`
		Unrecordable []archive.Unrecordable `json:"unrecordable"`
	}{Version: archive.FormatVersion, Meta: archived.Meta(), Deliveries: rows, Unrecordable: archived.Unrecordable()})
}

func writeOneDelivery(out io.Writer, archived *archive.Archive, sequence uint64, withBody bool) error {
	delivery, err := archived.Delivery(sequence)
	if err != nil {
		return err
	}
	result := struct {
		archive.Delivery
		BodyBytes []byte `json:"body_bytes,omitempty"`
	}{Delivery: delivery}
	if withBody {
		body, err := archived.ReadBody(delivery)
		if err != nil {
			return err
		}
		result.BodyBytes = body
	}
	return writeJSON(out, result)
}

func archiveVerifyCommand(args []string, out, diagnostic io.Writer) error {
	flags := newFlags("archive-verify", diagnostic)
	root := flags.String("archive", "", "portable archive directory")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if *root == "" {
		return &exitError{2, errors.New("archive is required")}
	}
	archived, err := archive.Open(*root)
	if err != nil {
		return err
	}
	result, err := archived.Verify()
	if writeErr := writeJSON(out, result); writeErr != nil {
		return errors.Join(err, writeErr)
	}
	if err != nil {
		return err
	}
	if len(result.Issues) != 0 {
		return &exitError{3, fmt.Errorf("%d archive integrity issues", len(result.Issues))}
	}
	return nil
}
