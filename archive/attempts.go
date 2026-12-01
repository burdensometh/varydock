package archive

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"

	"varydock/observe"
	"varydock/store"
)

// AttemptRecord is one proxy request's exchange trail, kept so that source
// failures and downstream disconnects remain traceable by sequence even though
// they are never counted as completed deliveries.
type AttemptRecord struct {
	Version  int               `json:"version"`
	Sequence uint64            `json:"sequence"`
	At       string            `json:"at"`
	Resource store.Resource    `json:"resource"`
	Method   string            `json:"method"`
	Outcome  observe.Outcome   `json:"outcome"`
	Status   int               `json:"status,omitempty"`
	Failure  string            `json:"failure,omitempty"`
	Reason   string            `json:"reason,omitempty"`
	Attempts []observe.Attempt `json:"attempts"`
}

// WriteAttempts exports the full attempt trail (including failed and canceled
// sequences) to attempts.v1.jsonl inside the archive. It is rebuilt from the
// source journal on every run, so the file is idempotent and resumable.
func (e *Exporter) writeAttempts(ctx context.Context) error {
	path := filepath.Join(e.target.root, attemptsFile)
	temp, err := os.CreateTemp(e.target.root, ".pending-")
	if err != nil {
		return err
	}
	tempName := temp.Name()
	cleanup := func() {
		temp.Close()
		os.Remove(tempName)
	}
	writer := bufio.NewWriterSize(temp, 64<<10)
	filter := observe.Filter{Origin: e.options.Origin, Target: e.options.Target}
	err = observe.ReadEvents(observe.JournalPath(e.options.SourceRoot), func(event observe.Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !filter.Includes(event) {
			return nil
		}
		reason, _ := classifyUnrecordable(event)
		record := AttemptRecord{
			Version: FormatVersion, Sequence: event.Sequence, At: event.At.Format("2006-01-02T15:04:05.999999999Z07:00"),
			Resource: event.Resource, Method: event.Method, Outcome: event.Outcome, Status: event.Status,
			Failure: event.Failure, Reason: reason, Attempts: event.Attempts,
		}
		raw, err := json.Marshal(record)
		if err != nil {
			return err
		}
		if _, err := writer.Write(append(raw, '\n')); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		cleanup()
		return err
	}
	if err := writer.Flush(); err != nil {
		cleanup()
		return err
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := temp.Close(); err != nil {
		os.Remove(tempName)
		return err
	}
	if err := os.Rename(tempName, path); err != nil {
		os.Remove(tempName)
		return err
	}
	return syncDirectory(e.target.root)
}
