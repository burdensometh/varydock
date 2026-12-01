package archive

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"varydock/store"
)

// copyObject makes a verified, content-addressed copy of one source body.
// Objects are immutable once verified, so a second delivery referencing the
// same digest reuses the existing file only after re-checking its hash; a
// tampered file is replaced from the source.
func copyObject(sourceRoot string, target layout, ref store.Object) (created bool, err error) {
	destination := target.objectPath(ref.SHA256)
	if info, statErr := os.Stat(destination); statErr == nil &&
		info.Mode().IsRegular() && info.Size() == ref.Bytes &&
		verifyObject(destination, ref) == nil {
		return false, nil
	}

	source := filepath.Join(sourceRoot, "objects", ref.SHA256)
	reader, err := os.Open(source)
	if err != nil {
		return false, err
	}
	info, err := reader.Stat()
	if err != nil {
		reader.Close()
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() != ref.Bytes {
		reader.Close()
		return false, errors.Join(store.ErrCorrupt, errors.New("source object size or type mismatch"))
	}

	temp, err := os.CreateTemp(target.objects, ".pending-")
	if err != nil {
		reader.Close()
		return false, err
	}
	tempName := temp.Name()
	cleanup := func() {
		temp.Close()
		os.Remove(tempName)
	}

	hash := sha256.New()
	written, err := io.Copy(io.MultiWriter(temp, hash), io.LimitReader(reader, ref.Bytes+1))
	closeErr := reader.Close()
	if err != nil {
		cleanup()
		return false, err
	}
	if closeErr != nil {
		cleanup()
		return false, closeErr
	}
	if written != ref.Bytes || hex.EncodeToString(hash.Sum(nil)) != ref.SHA256 {
		cleanup()
		return false, errors.Join(store.ErrCorrupt, errors.New("archived object failed verification"))
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return false, err
	}
	if err := temp.Close(); err != nil {
		os.Remove(tempName)
		return false, err
	}
	if err := os.Chmod(tempName, 0o600); err != nil {
		os.Remove(tempName)
		return false, err
	}
	if err := os.Rename(tempName, destination); err != nil {
		os.Remove(tempName)
		return false, err
	}
	return true, syncDirectory(target.objects)
}

func verifyObject(path string, ref store.Object) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(file, ref.Bytes+1))
	if err != nil {
		return err
	}
	if n != ref.Bytes || hex.EncodeToString(hash.Sum(nil)) != ref.SHA256 {
		return store.ErrCorrupt
	}
	return nil
}

// lockFile takes an advisory exclusive lock so two export runs cannot write
// the same destination concurrently.
func lockFile(root string) (*os.File, error) {
	path := filepath.Join(root, ".archive.lock")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrArchiveLocked
		}
		return nil, err
	}
	return file, nil
}
