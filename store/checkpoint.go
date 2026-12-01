package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

type CheckpointOptions struct {
	Source      string
	Destination string
	Retained    bool
	Extra       func(context.Context, string) error
}

type Checkpoint struct {
	Version     int    `json:"version"`
	Destination string `json:"destination"`
	Manifests   int    `json:"manifests"`
	Objects     int    `json:"objects"`
	Bytes       int64  `json:"object_bytes"`
	Visible     bool   `json:"visible"`
	Durable     bool   `json:"durable"`
}

func FreezeV1(ctx context.Context, options CheckpointOptions) (result Checkpoint, err error) {
	result.Version = SegmentFormat
	reader, err := Inspect(options.Source)
	if err != nil {
		return result, err
	}
	target, err := freezeTarget(options.Source, options.Destination)
	if err != nil {
		return result, err
	}
	result.Destination = target
	lock, err := exclusiveRead(reader.layout.root)
	if err != nil {
		return result, err
	}
	defer lock.Close()

	manifests, err := reader.Manifests()
	if err != nil {
		return result, err
	}
	objects, err := checkpointObjects(reader, manifests, options.Retained)
	if err != nil {
		return result, err
	}
	stage, err := os.MkdirTemp(filepath.Dir(target), ".varydock-checkpoint-")
	if err != nil {
		return result, err
	}
	defer func() {
		if !result.Visible {
			err = errors.Join(err, os.RemoveAll(stage))
		}
	}()
	destination := paths(stage)
	if err := destination.create(); err != nil {
		return result, err
	}
	if err := writeCheckpoint(ctx, reader.layout, destination, manifests, objects, &result); err != nil {
		return result, err
	}
	if options.Extra != nil {
		if err := options.Extra(ctx, stage); err != nil {
			return result, err
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := syncDirectory(stage); err != nil {
		return result, err
	}
	// Mkdir claims the final directory name without replacing an existing
	// directory. The following rename exchanges our own empty claim for v1.
	if err := os.Mkdir(target, 0o700); err != nil {
		return result, err
	}
	if err := syscall.Rename(stage, target); err != nil {
		return result, errors.Join(err, os.Remove(target))
	}
	result.Visible = true
	if err := syncDirectory(filepath.Dir(target)); err != nil {
		return result, err
	}
	result.Durable = true
	return result, nil
}

func freezeTarget(source, destination string) (string, error) {
	if destination == "" {
		return "", errors.New("checkpoint destination is required")
	}
	source, err := filepath.EvalSymlinks(source)
	if err != nil {
		return "", err
	}
	source, err = filepath.Abs(source)
	if err != nil {
		return "", err
	}
	destination, err = filepath.Abs(destination)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(destination))
	if err != nil {
		return "", err
	}
	target := filepath.Join(parent, filepath.Base(destination))
	relative, err := filepath.Rel(source, target)
	if err != nil {
		return "", err
	}
	if relative != ".." && !strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
		return "", errors.New("checkpoint destination must be outside the source cache")
	}
	if _, err := os.Lstat(target); err == nil {
		return "", fmt.Errorf("checkpoint destination already exists: %s", target)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return target, nil
}

func exclusiveRead(root string) (*os.File, error) {
	f, err := os.Open(filepath.Join(root, ".writer.lock"))
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, err
	}
	return f, nil
}

func checkpointObjects(reader *Reader, manifests []Manifest, retained bool) ([]Object, error) {
	references, err := collectReferences(manifests)
	if err != nil {
		return nil, err
	}
	inventory, err := reader.Objects()
	if err != nil {
		return nil, err
	}
	selected := make([]Object, 0, len(inventory))
	for _, ref := range inventory {
		if active, ok := references[ref.SHA256]; ok {
			if active.Bytes != ref.Bytes {
				return nil, fmt.Errorf("%w: incorrect length for %s", ErrCorrupt, ref.SHA256)
			}
			selected = append(selected, active)
			delete(references, ref.SHA256)
		} else if retained {
			selected = append(selected, ref)
		}
	}
	if len(references) != 0 {
		return nil, fmt.Errorf("%w: %d active objects are unavailable", ErrCorrupt, len(references))
	}
	return selected, nil
}

func writeCheckpoint(ctx context.Context, source, target layout, manifests []Manifest, objects []Object, result *Checkpoint) error {
	for _, object := range objects {
		if err := copyBody(ctx, source, target, object); err != nil {
			return fmt.Errorf("checkpoint object %s: %w", object.SHA256, err)
		}
		result.Objects++
		result.Bytes += object.Bytes
	}
	for _, manifest := range manifests {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := manifest.Resource.Key()
		if err := copyState(source, target, key); err != nil {
			return err
		}
		result.Manifests++
	}
	lock, err := os.OpenFile(filepath.Join(target.root, ".writer.lock"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	return errors.Join(lock.Sync(), lock.Close())
}

// copyState preserves the native byte representation of whichever format the
// resource uses: a single v1 manifest file or a directory of v2 segments.
func copyState(source, target layout, key string) error {
	if _, err := os.Stat(source.indexPath(key)); err == nil {
		entries, err := os.ReadDir(source.segmentDir(key))
		if err != nil {
			return err
		}
		if err := os.MkdirAll(target.segmentDir(key), 0o750); err != nil {
			return err
		}
		for _, entry := range entries {
			raw, err := os.ReadFile(filepath.Join(source.segmentDir(key), entry.Name()))
			if err != nil {
				return err
			}
			destination := filepath.Join(target.segmentDir(key), entry.Name())
			if _, err := replace(destination, raw, nil); err != nil {
				return err
			}
		}
		return syncDirectory(target.segmentDir(key))
	}
	raw, err := os.ReadFile(source.statePath(key))
	if err != nil {
		return err
	}
	if _, err := replace(target.statePath(key), raw, nil); err != nil {
		return err
	}
	return nil
}

func copyBody(ctx context.Context, source, target layout, ref Object) error {
	from, err := source.pin(ref)
	if err != nil {
		return err
	}
	defer from.Close()
	dst, err := os.OpenFile(target.objectPath(ref.SHA256), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer dst.Close()
	hash := sha256.New()
	r := &contextReader{ctx: ctx, reader: io.NewSectionReader(from.file, 0, ref.Bytes)}
	n, err := io.Copy(io.MultiWriter(dst, hash), r)
	if err != nil {
		return err
	}
	if n != ref.Bytes || hex.EncodeToString(hash.Sum(nil)) != ref.SHA256 {
		return ErrCorrupt
	}
	return errors.Join(dst.Sync(), syncDirectory(target.objects))
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(destination []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(destination)
}
