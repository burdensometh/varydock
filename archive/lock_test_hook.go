package archive

// HoldLockForTest acquires the destination write lock and returns its release
// function. It exists so external tests can deterministically prove that a
// concurrent export is refused; production code takes the lock inside Export.
func HoldLockForTest(destination string) (func(), error) {
	target := paths(destination)
	if err := target.create(); err != nil {
		return nil, err
	}
	file, err := lockFile(target.root)
	if err != nil {
		return nil, err
	}
	return func() { _ = file.Close() }, nil
}
