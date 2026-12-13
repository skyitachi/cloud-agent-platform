package store

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// NewID returns a 128-bit random hex id. It is used for rows whose id is not
// supplied by the caller (events, snapshots).
func NewID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return time.Now().UTC().Format("20060102150405.000000000")
	}
	return hex.EncodeToString(b[:])
}
