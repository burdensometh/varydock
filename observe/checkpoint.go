package observe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
)

type JournalCheckpoint struct {
	Events uint64 `json:"events"`
	Bytes  int64  `json:"bytes"`
}

func CopyJournal(ctx context.Context, source, destination string) (result JournalCheckpoint, err error) {
	input, err := os.Open(JournalPath(source))
	if err != nil {
		return result, err
	}
	defer input.Close()
	output, err := os.OpenFile(JournalPath(destination), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, output.Close()) }()
	// scan enforces v1 ordering while the tee preserves the original wire bytes.
	n, err := scan(io.TeeReader(input, output), func(e Event) error {
		result.Events = e.Sequence
		return ctx.Err()
	})
	if err != nil {
		return result, fmt.Errorf("copy v1 journal: %w", err)
	}
	result.Bytes = n
	return result, output.Sync()
}
