// Package diffexport stores the RBD diff of a snapshot as resumable parts.
package diffexport

import (
	"io"
)

// PartStorer stores one exported diff part. StorePart must close stream even
// when it fails, and must make the part data durable before it returns nil,
// because the caller records the checkpoint right after that.
type PartStorer interface {
	StorePart(snapshotID, partIndex int, stream io.ReadCloser, checksumChunkSize uint64) error
}
