package aip

import (
	"encoding/base32"
	"encoding/binary"
	"time"

	"github.com/malonaz/core/go/uuid"
)

//nolint:gochecknoglobals
var base32Encoding = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// NewSystemGenerated returns a new system-generated resource ID.
func NewSystemGeneratedResourceID() string {
	return uuid.MustNewV7().String()
}

// NewSystemGenerated returns a new system-generated resource ID encoded as base32 lowercase.
func NewSystemGeneratedBase32ResourceID() string {
	id := uuid.MustNewV7()
	return base32Encoding.EncodeToString(id[:])
}

// ResourceIDCreateTime returns when a system-generated resource ID, base32 or not, was generated, to the millisecond.
// It reports false for any other ID, a deterministic one included: only a UUIDv7 carries its time.
func ResourceIDCreateTime(resourceID string) (time.Time, bool) {
	id, err := uuid.Parse(resourceID)
	if err != nil {
		bytes, err := base32Encoding.DecodeString(resourceID)
		if err != nil || len(bytes) != len(id) {
			return time.Time{}, false
		}
		copy(id[:], bytes)
	}
	if id.Version() != 7 {
		return time.Time{}, false
	}
	milliseconds := int64(binary.BigEndian.Uint64(id[:8]) >> 16)
	return time.UnixMilli(milliseconds), true
}

// NewDeterministicBase32ResourceID returns a deterministic base32-encoded resource ID
// derived from a namespace UUID and a name string using UUIDv5.
func NewDeterministicBase32ResourceID(namespace uuid.UUID, name string) string {
	id := uuid.NewV5(namespace, name)
	return base32Encoding.EncodeToString(id[:])
}
