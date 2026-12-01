// Package archive builds and reads portable archives of HTTP deliveries that
// were completed by a VaryDock v1 proxy. An archive is self-contained: it keeps
// the exact end-to-end headers and body object of every completed delivery,
// keyed by the proxy journal's request sequence number. Later representation
// generations and cache collection in the source do not alter archived data.
package archive

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// FormatVersion is the on-disk archive format revision.
const FormatVersion = 1

const (
	metaFile      = "meta.json"
	indexFile     = "index.json"
	attemptsFile  = "attempts.v1.jsonl"
	deliveriesDir = "deliveries"
	objectsDir    = "objects"
)

// Unrecordable reasons explain why a journal sequence has no archived delivery.
const (
	// ReasonUncompleted covers origin failures, capacity rejections and every
	// other outcome that never wrote a complete response.
	ReasonUncompleted = "uncompleted"
	// ReasonCanceled marks a downstream disconnect before or during the write.
	ReasonCanceled = "canceled"
	// ReasonBypass marks a response that the proxy was asked not to store, so
	// no end-to-end representation exists on disk.
	ReasonBypass = "not-stored"
	// ReasonSuperseded marks a delivery whose generation was replaced before
	// the archive captured it, or whose body object was already collected.
	ReasonSuperseded = "generation-unavailable"
)

// ErrArchiveLocked reports that a destination is already being written.
var ErrArchiveLocked = errors.New("archive destination is already in use")

type layout struct {
	root       string
	deliveries string
	objects    string
}

func paths(root string) layout {
	return layout{
		root:       root,
		deliveries: filepath.Join(root, deliveriesDir),
		objects:    filepath.Join(root, objectsDir),
	}
}

func (p layout) create() error {
	for _, dir := range []string{p.root, p.deliveries, p.objects} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return err
		}
	}
	return syncDirectory(p.root)
}

func (p layout) deliveryPath(sequence uint64) string {
	return filepath.Join(p.deliveries, sequenceName(sequence))
}

func (p layout) objectPath(sha string) string {
	return filepath.Join(p.objects, sha)
}

func sequenceName(sequence uint64) string {
	// Fixed width keeps directory listing ordered and unambiguous.
	return leftPad(sequence) + ".json"
}

func leftPad(sequence uint64) string {
	digits := strconvAppend(sequence)
	if len(digits) >= 20 {
		return digits
	}
	return strings.Repeat("0", 20-len(digits)) + digits
}

func strconvAppend(sequence uint64) string {
	if sequence == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for sequence > 0 {
		i--
		buf[i] = byte('0' + sequence%10)
		sequence /= 10
	}
	return string(buf[i:])
}
