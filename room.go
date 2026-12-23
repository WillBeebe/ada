package ada

import (
	"errors"
	"io/fs"

	"github.com/WillBeebe/mater"
	memoriamater "github.com/WillBeebe/memoria/mater"
)

// Choice is empty for abstention, represented as null on the wire.
type Choice = memoriamater.Choice

// Forecast is the immutable room projection published by Memoria's Mater Watcher.
type Forecast = memoriamater.Forecast

// Room wraps github.com/WillBeebe/memoria/mater.Watcher for read-only Design-B
// pinned Memoria snapshot projections.
type Room struct {
	*memoriamater.Watcher
}

// SnapshotBound matches bank.Open's maximum encoded snapshot size.
const SnapshotBound = memoriamater.SnapshotBound

// NewRoom binds a query to Memoria's fixed three-symbol study via
// github.com/WillBeebe/memoria/mater.Watcher. Only the host supplies trusted
// SHA-256 digests; no mutable manifest or <room>/current pointer is consulted.
func NewRoom(root fs.FS, tenant, room string, x, y int, limits mater.Limits) (*Room, error) {
	return NewRoomWithOptions(root, tenant, room, x, y, limits, mater.Options{})
}

// NewRoomWithOptions binds a pinned Memoria room Watcher with custom Mater Options.
func NewRoomWithOptions(root fs.FS, tenant, room string, x, y int, limits mater.Limits, opts mater.Options) (*Room, error) {
	if tenant == "" {
		return nil, errors.New("ada: room tenant is required")
	}
	w, err := memoriamater.NewWatcher(memoriamater.Config{
		Root:    root,
		Tenant:  tenant,
		Room:    room,
		X:       x,
		Y:       y,
		Limits:  limits,
		Options: opts,
	})
	if err != nil {
		return nil, err
	}
	return &Room{Watcher: w}, nil
}
