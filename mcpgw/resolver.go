package mcpgw

import (
	"context"
	"errors"
)

var (
	// ErrUnauthorized indicates a missing, malformed, or unknown launch/admin token.
	ErrUnauthorized = errors.New("mcpgw: unauthorized")
	// ErrRouteRevoked indicates a launch route that was explicitly revoked.
	ErrRouteRevoked = errors.New("mcpgw: route revoked")
	// ErrToolNotAllowed indicates a tool excluded from the launch's filtered catalog.
	ErrToolNotAllowed = errors.New("mcpgw: tool not allowed")
	// ErrCatalogInvalid indicates a malformed server/tool catalog or normalized name collision.
	ErrCatalogInvalid = errors.New("mcpgw: invalid tool catalog")
	// ErrStoreConflict indicates a non-matching digest already exists under the store key.
	ErrStoreConflict = errors.New("mcpgw: store digest conflict")
	// ErrStoreDigestMismatch indicates a store entry's digest does not match its payload bytes.
	ErrStoreDigestMismatch = errors.New("mcpgw: store digest mismatch")
	// ErrStoreInvalidKey indicates an invalid store namespace or key.
	ErrStoreInvalidKey = errors.New("mcpgw: invalid store namespace or key")
	// ErrNonLoopbackAddr indicates a non-loopback listen address was configured.
	ErrNonLoopbackAddr = errors.New("mcpgw: listen address must be loopback")
	// ErrRunBindingConflict indicates an open run's binding conflicts with a new OpenRun request.
	ErrRunBindingConflict = errors.New("mcpgw: run binding conflict")
)

// Resolver supplies per-launch MCP tool catalogs and executes authorized tool calls
// for an opened workflow run.
type Resolver interface {
	Catalog(ctx context.Context, meta LaunchMeta) ([]Server, error)
	Resolve(ctx context.Context, call Call) (Reply, error)
	Close(ctx context.Context) error
}

// ResolverFactory opens a run-scoped Resolver for ref.
type ResolverFactory func(ctx context.Context, ref RunRef) (Resolver, error)

// OpenRun invokes f(ctx, ref), returning an error when f is nil.
func (f ResolverFactory) OpenRun(ctx context.Context, ref RunRef) (Resolver, error) {
	if f == nil {
		return nil, errors.New("mcpgw: nil ResolverFactory")
	}
	return f(ctx, ref)
}
