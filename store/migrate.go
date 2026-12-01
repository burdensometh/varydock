package store

import (
	"fmt"

	"varydock/variant"
)

// MigrationReport summarizes an identity-encoding migration. A migration is
// per-manifest and per-record: partially migrated caches are valid, so the
// same run can be stopped and retried safely.
type MigrationReport struct {
	Manifests       int `json:"manifests_seen"`
	Converted       int `json:"manifests_converted"`
	SkippedCurrent  int `json:"manifests_already_current"`
	V1Records       int `json:"v1_records_seen"`
	V2Records       int `json:"v2_records_seen"`
	ConvertedRecord int `json:"records_converted"`
}

// MigrateIdentityEncoding rewrites legacy v1 variant identity encodings into
// the versioned reversible v2 envelope. It requires the cache writer to be
// stopped: a shared lock is taken the same way FreezeV1 does.
//
// Each manifest is transcoded independently and replaced atomically. Records
// already on v2 are skipped, so re-running after an interruption never turns
// one variant into two, and caches containing both encodings remain readable
// throughout.
func MigrateIdentityEncoding(root string) (MigrationReport, error) {
	report := MigrationReport{}
	reader, err := Inspect(root)
	if err != nil {
		return report, err
	}
	lock, err := exclusiveRead(reader.layout.root)
	if err != nil {
		return report, err
	}
	defer lock.Close()

	keys, err := reader.layout.keys()
	if err != nil {
		return report, err
	}
	for _, key := range keys {
		manifest, err := reader.layout.read(key)
		if err != nil {
			return report, fmt.Errorf("migrate resource %s: %w", key, err)
		}
		report.Manifests++
		next := Manifest{
			Version:  manifest.Version,
			Resource: manifest.Resource,
			Revision: manifest.Revision,
			Records:  make([]Record, 0, len(manifest.Records)),
		}
		needsWrite := false
		for _, record := range manifest.Records {
			switch record.IdentityVersion() {
			case variant.VersionV1:
				report.V1Records++
				// Re-encode through the canonical identity: the fingerprint is
				// recomputed during marshal, so the variant key cannot drift.
				converted := record
				converted.encoding = variant.VersionV2
				next.Records = append(next.Records, converted)
				needsWrite = true
				report.ConvertedRecord++
			case variant.VersionV2:
				report.V2Records++
				next.Records = append(next.Records, record)
			default:
				return report, fmt.Errorf("%w: resource %s has an unknown identity encoding", ErrCorrupt, key)
			}
		}
		if !needsWrite {
			report.SkippedCurrent++
			continue
		}
		// write() revalidates the whole manifest and stages it before the
		// atomic rename, so a crash leaves either the old or the new file.
		if _, err := reader.layout.write(key, next, nil); err != nil {
			return report, fmt.Errorf("migrate resource %s: %w", key, err)
		}
		report.Converted++
	}
	return report, nil
}
