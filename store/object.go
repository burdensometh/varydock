package store

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// streamBufferBytes bounds the heap a single body stream can use, so the
// peak extra memory of a cached response does not grow with the object size.
const streamBufferBytes = 128 << 10

type Lease struct {
	file  *os.File
	ref   Object
	count *counters
}

func (l *Lease) Reference() Object {
	return l.ref
}

func (l *Lease) Close() error {
	return l.file.Close()
}

func (l *Lease) Read() ([]byte, error) {
	data := make([]byte, int(l.ref.Bytes))
	n, err := l.file.ReadAt(data, 0)
	if l.count != nil {
		l.count.bodyBytes.Add(uint64(n))
	}
	if err != nil && !(errors.Is(err, io.EOF) && int64(n) == l.ref.Bytes) {
		return nil, fmt.Errorf("%w: %s: %v", ErrCorrupt, l.ref.SHA256, err)
	}
	if int64(n) != l.ref.Bytes || digest(data) != l.ref.SHA256 {
		return nil, fmt.Errorf("%w: %s: body fingerprint mismatch", ErrCorrupt, l.ref.SHA256)
	}
	if info, err := l.file.Stat(); err != nil || info.Size() != l.ref.Bytes {
		return nil, fmt.Errorf("%w: %s: body size changed", ErrCorrupt, l.ref.SHA256)
	}
	return data, nil
}

func (l *Lease) Verify() error {
	hash := sha256.New()
	count, err := io.Copy(hash, io.NewSectionReader(l.file, 0, l.ref.Bytes))
	if err != nil {
		return err
	}
	info, err := l.file.Stat()
	if err != nil {
		return err
	}
	if count != l.ref.Bytes || info.Size() != l.ref.Bytes || hex.EncodeToString(hash.Sum(nil)) != l.ref.SHA256 {
		return fmt.Errorf("%w: %s: content mismatch", ErrCorrupt, l.ref.SHA256)
	}
	return nil
}

// WriteTo streams the verified body through a fixed-size buffer. The lease's
// open file pins the selected generation's bytes for the whole write: object
// files are replaced only by atomic rename, so a concurrent refresh or
// collection cannot change what this lease reads.
func (l *Lease) WriteTo(w io.Writer) (written int64, err error) {
	defer func() {
		if l.count != nil {
			l.count.bodyBytes.Add(uint64(written))
		}
	}()
	size := int64(streamBufferBytes)
	if l.ref.Bytes < size {
		size = l.ref.Bytes
	}
	buffer := make([]byte, size)
	reader := io.NewSectionReader(l.file, 0, l.ref.Bytes)
	for {
		n, readErr := reader.Read(buffer)
		if n > 0 {
			count, writeErr := w.Write(buffer[:n])
			written += int64(count)
			if writeErr != nil {
				return written, writeErr
			}
			if count != n {
				return written, io.ErrShortWrite
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return written, readErr
		}
	}
	if written != l.ref.Bytes {
		return written, fmt.Errorf("%w: %s: incomplete body stream", ErrCorrupt, l.ref.SHA256)
	}
	return written, nil
}

func (c *Cache) Pin(record Record) (*Lease, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.lock == nil {
		return nil, ErrClosed
	}
	lease, err := c.layout.pin(record.Object)
	if err != nil {
		c.stats.readFailures.Add(1)
		return nil, err
	}
	c.stats.bodyOpens.Add(1)
	lease.count = &c.stats
	return lease, nil
}

// PinVerified pins the record's object and verifies the whole body before
// returning, so a success status can be sent before the body is streamed.
// Verification failures count as read failures, matching a buffered Read.
func (c *Cache) PinVerified(record Record) (*Lease, error) {
	lease, err := c.Pin(record)
	if err != nil {
		return nil, err
	}
	if err := lease.Verify(); err != nil {
		c.stats.readFailures.Add(1)
		lease.Close()
		return nil, err
	}
	return lease, nil
}

func (c *Cache) Read(record Record) ([]byte, error) {
	lease, err := c.Pin(record)
	if err != nil {
		return nil, err
	}
	defer lease.Close()
	body, err := lease.Read()
	if err != nil {
		c.stats.readFailures.Add(1)
	}
	return body, err
}

func (p layout) pin(ref Object) (*Lease, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	file, err := os.Open(p.objectPath(ref.SHA256))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrCorrupt, ref.SHA256, err)
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != ref.Bytes {
		file.Close()
		return nil, fmt.Errorf("%w: %s: invalid body size or type", ErrCorrupt, ref.SHA256)
	}
	return &Lease{file: file, ref: ref}, nil
}

func (c *Cache) ensureObject(ref Object, body []byte) (bool, error) {
	path := c.layout.objectPath(ref.SHA256)
	if lease, err := c.layout.pin(ref); err == nil {
		err = lease.Verify()
		lease.Close()
		if err == nil {
			return false, nil
		}
	}
	return replace(path, body, nil)
}

func (c *Cache) removeUnreferencedObject(ref Object) error {
	for _, s := range c.current {
		for _, r := range s.data.Records {
			if r.Object.SHA256 == ref.SHA256 {
				return nil
			}
		}
	}
	if err := os.Remove(c.layout.objectPath(ref.SHA256)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDirectory(c.layout.objects)
}

type Collection struct {
	Candidates   []Object `json:"candidates"`
	Removed      []Object `json:"removed"`
	LogicalBytes int64    `json:"logical_bytes"`
}

func (c *Cache) Collect(apply bool) (Collection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := Collection{Candidates: []Object{}, Removed: []Object{}}
	if c.lock == nil {
		return result, ErrClosed
	}
	objects, err := listedObjects(c.layout.objects)
	if err != nil {
		return result, err
	}
	active := activeObjects(c.current)
	var problems []error
	for _, ref := range objects {
		if _, keep := active[ref.SHA256]; keep {
			continue
		}
		result.Candidates = append(result.Candidates, ref)
		if !apply {
			continue
		}
		if err := os.Remove(filepath.Join(c.layout.objects, ref.SHA256)); err != nil {
			problems = append(problems, err)
			continue
		}
		result.LogicalBytes += ref.Bytes
		result.Removed = append(result.Removed, ref)
	}
	if len(result.Removed) > 0 {
		problems = append(problems, syncDirectory(c.layout.objects))
	}
	return result, errors.Join(problems...)
}
