package mcpgw

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultSingleFlightLeaseTTL     = 30 * time.Second
	defaultSingleFlightPollInterval = 50 * time.Millisecond
)

// LeaseHandle represents an acquired cross-process single-flight lease.
type LeaseHandle interface {
	Renew(ttl time.Duration) error
	Release() error
}

// LeaseStore coordinates cross-process single-flight preparation leases per
// (namespace, key). Implementations such as *fsstore.Store use kernel flock
// descriptors so crashed leader processes surrender leases immediately.
type LeaseStore interface {
	TryAcquireLease(ctx context.Context, namespace, key string, ttl time.Duration) (LeaseHandle, bool, error)
}

// PreparedEntry holds the resolved Reply and optional raw Store payload/digest
// produced by SingleFlightConfig.Prepare.
type PreparedEntry struct {
	Reply   Reply
	Payload json.RawMessage   // exact bytes persisted to Store (defaults to JSON-encoded Reply without HTML escaping)
	Digest  string            // defaults to CanonicalJSONDigest(Payload), or raw SHA-256 hex for non-JSON payloads
	Meta    map[string]string // optional StoreEntry.Meta persisted alongside Payload
}

// SingleFlightConfig configures a reusable SingleFlightResolver with optional
// content-addressed Store persistence and cross-process LeaseStore coordination.
type SingleFlightConfig struct {
	Catalog            func(ctx context.Context, meta LaunchMeta) ([]Server, error)
	Store              Store
	Leases             LeaseStore // optional; enables cross-process single-flight coordination
	Namespace          func(call Call) (string, error)
	Key                func(call Call) (key string, cacheable bool, err error)
	Prepare            func(ctx context.Context, call Call) (PreparedEntry, error)
	Decode             func(entry StoreEntry) (Reply, error) // optional; default decodes Reply JSON
	LeaseTTL           time.Duration                         // default 30s; renewed at TTL/3
	PollInterval       time.Duration                         // cross-process waiter poll interval, default 50ms
	PrepareTimeout     time.Duration                         // optional preparation deadline
	DetachCallerCancel bool                                  // if true, leader finishes prep even if all initial callers cancel
	Close              func(ctx context.Context) error
}

type sfMapKey struct {
	namespace string
	key       string
}

type sfFlight struct {
	done       chan struct{}
	flightCtx  context.Context
	cancelFunc context.CancelFunc
	waiters    int
	leaderSeq  atomic.Int32

	reply     Reply
	fromStore bool
	stored    bool
	err       error
}

// SingleFlightResolver implements Resolver with in-process single-flight
// coalescing, optional Store read/write caching, and optional cross-process
// LeaseStore leader election and crash takeover.
type SingleFlightResolver struct {
	cfg          SingleFlightConfig
	leaseTTL     time.Duration
	pollInterval time.Duration
	closeCtx     context.Context
	closeCancel  context.CancelFunc

	mu        sync.Mutex
	closed    bool
	inFlight  map[sfMapKey]*sfFlight
	flightsWG sync.WaitGroup
}

var _ Resolver = (*SingleFlightResolver)(nil)

// NewSingleFlightResolver validates cfg and constructs a SingleFlightResolver.
func NewSingleFlightResolver(cfg SingleFlightConfig) (*SingleFlightResolver, error) {
	if cfg.Catalog == nil {
		return nil, errors.New("mcpgw: nil SingleFlightConfig.Catalog")
	}
	if cfg.Prepare == nil {
		return nil, errors.New("mcpgw: nil SingleFlightConfig.Prepare")
	}
	if (cfg.Store != nil || cfg.Leases != nil) && cfg.Key == nil {
		return nil, errors.New("mcpgw: SingleFlightConfig.Key is required when Store or Leases is set")
	}

	ttl := cfg.LeaseTTL
	if ttl <= 0 {
		ttl = defaultSingleFlightLeaseTTL
	}
	poll := cfg.PollInterval
	if poll <= 0 {
		poll = defaultSingleFlightPollInterval
	}
	if ttl/4 > 0 && poll > ttl/4 {
		poll = max(time.Millisecond, ttl/4)
	}
	if cfg.Decode == nil {
		cfg.Decode = defaultDecodeStoreReply
	}

	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &SingleFlightResolver{
		cfg:          cfg,
		leaseTTL:     ttl,
		pollInterval: poll,
		closeCtx:     closeCtx,
		closeCancel:  closeCancel,
		inFlight:     make(map[sfMapKey]*sfFlight),
	}, nil
}

func defaultDecodeStoreReply(entry StoreEntry) (Reply, error) {
	var rep Reply
	if err := json.Unmarshal(entry.Payload, &rep); err != nil {
		return Reply{}, err
	}
	return rep, nil
}

func cloneReply(r Reply) Reply {
	cp := r
	if r.Content != nil {
		cp.Content = make([]ContentBlock, len(r.Content))
		for i, b := range r.Content {
			cb := b
			cb.Resource = slices.Clone(b.Resource)
			cb.Annotations = slices.Clone(b.Annotations)
			cb.Meta = slices.Clone(b.Meta)
			if b.Size != nil {
				sz := *b.Size
				cb.Size = &sz
			}
			cp.Content[i] = cb
		}
	}
	cp.StructuredContent = slices.Clone(r.StructuredContent)
	cp.ResultMeta = slices.Clone(r.ResultMeta)
	cp.Meta = maps.Clone(r.Meta)
	return cp
}

func marshalExactReplyJSON(r Reply) (json.RawMessage, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(r); err != nil {
		return nil, err
	}
	raw := buf.Bytes()
	if len(raw) > 0 && raw[len(raw)-1] == '\n' {
		raw = raw[:len(raw)-1]
	}
	return json.RawMessage(slices.Clone(raw)), nil
}

func (r *SingleFlightResolver) decodeStoreHit(entry StoreEntry) (Reply, error) {
	rep, err := r.cfg.Decode(entry)
	if err != nil {
		return Reply{}, err
	}
	rep = cloneReply(rep)
	rep.CacheHit = true
	if rep.CacheEntryID == "" {
		rep.CacheEntryID = entry.Digest
	}
	return rep, nil
}

// Catalog returns the launch's tool catalog via SingleFlightConfig.Catalog.
func (r *SingleFlightResolver) Catalog(ctx context.Context, meta LaunchMeta) ([]Server, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.closeCtx.Err(); err != nil {
		return nil, errors.New("mcpgw: SingleFlightResolver is closed")
	}
	return r.cfg.Catalog(ctx, meta)
}

func (r *SingleFlightResolver) withPrepareTimeout(base context.Context) (context.Context, context.CancelFunc) {
	if r.cfg.PrepareTimeout > 0 {
		return context.WithTimeout(base, r.cfg.PrepareTimeout)
	}
	return context.WithCancel(base)
}

// Resolve executes or coalesces call using Store lookup, in-process single-flight,
// and optional cross-process LeaseStore coordination.
func (r *SingleFlightResolver) Resolve(ctx context.Context, call Call) (Reply, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Reply{}, err
	}
	if err := r.closeCtx.Err(); err != nil {
		return Reply{}, errors.New("mcpgw: SingleFlightResolver is closed")
	}

	if r.cfg.Key == nil {
		prepCtx, cancel := r.withPrepareTimeout(ctx)
		defer cancel()
		prep, err := r.cfg.Prepare(prepCtx, call)
		if err != nil {
			return Reply{}, err
		}
		return cloneReply(prep.Reply), nil
	}

	key, cacheable, err := r.cfg.Key(call)
	if err != nil {
		return Reply{}, err
	}
	if !cacheable {
		prepCtx, cancel := r.withPrepareTimeout(ctx)
		defer cancel()
		prep, err := r.cfg.Prepare(prepCtx, call)
		if err != nil {
			return Reply{}, err
		}
		return cloneReply(prep.Reply), nil
	}

	ns := "default"
	if r.cfg.Namespace != nil {
		ns, err = r.cfg.Namespace(call)
		if err != nil {
			return Reply{}, err
		}
	}

	if r.cfg.Store != nil {
		entry, hit, err := r.cfg.Store.Lookup(ctx, ns, key)
		if err != nil {
			return Reply{}, err
		}
		if hit {
			return r.decodeStoreHit(entry)
		}
	}

	mk := sfMapKey{namespace: ns, key: key}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return Reply{}, errors.New("mcpgw: SingleFlightResolver is closed")
	}
	flight, existing := r.inFlight[mk]
	if !existing {
		flightCtx, flightCancel := r.withPrepareTimeout(r.closeCtx)
		flight = &sfFlight{
			done:       make(chan struct{}),
			flightCtx:  flightCtx,
			cancelFunc: flightCancel,
			waiters:    1,
		}
		r.inFlight[mk] = flight
		r.flightsWG.Add(1)
		callSnapshot := call
		callSnapshot.Launch = call.Launch.Clone()
		callSnapshot.Arguments = slices.Clone(call.Arguments)
		go r.executeFlight(mk, flight, ns, key, callSnapshot)
	} else {
		flight.waiters++
	}
	r.mu.Unlock()

	select {
	case <-flight.done:
		if flight.err != nil {
			return Reply{}, flight.err
		}
		out := cloneReply(flight.reply)
		seq := flight.leaderSeq.Add(1)
		if flight.fromStore || (flight.stored && seq > 1) {
			out.CacheHit = true
		}
		return out, nil
	case <-ctx.Done():
		r.mu.Lock()
		flight.waiters--
		shouldCancel := flight.waiters == 0 && !r.cfg.DetachCallerCancel
		r.mu.Unlock()
		if shouldCancel {
			flight.cancelFunc()
		}
		return Reply{}, ctx.Err()
	}
}

func (r *SingleFlightResolver) executeFlight(mk sfMapKey, flight *sfFlight, ns, key string, call Call) {
	defer r.flightsWG.Done()
	defer flight.cancelFunc()
	defer func() {
		r.mu.Lock()
		if r.inFlight[mk] == flight {
			delete(r.inFlight, mk)
		}
		r.mu.Unlock()
		close(flight.done)
	}()

	rep, fromStore, stored, err := r.runFlightBody(flight.flightCtx, ns, key, call)
	flight.reply = rep
	flight.fromStore = fromStore
	flight.stored = stored
	flight.err = err
}

func (r *SingleFlightResolver) runFlightBody(ctx context.Context, ns, key string, call Call) (rep Reply, fromStore bool, stored bool, err error) {
	var lease LeaseHandle
	if r.cfg.Leases != nil {
		for {
			if r.cfg.Store != nil {
				entry, hit, lerr := r.cfg.Store.Lookup(ctx, ns, key)
				if lerr != nil {
					return Reply{}, false, false, lerr
				}
				if hit {
					decoded, derr := r.decodeStoreHit(entry)
					return decoded, true, true, derr
				}
			}
			h, acquired, aerr := r.cfg.Leases.TryAcquireLease(ctx, ns, key, r.leaseTTL)
			if aerr != nil {
				return Reply{}, false, false, aerr
			}
			if acquired {
				lease = h
				break
			}
			timer := time.NewTimer(r.pollInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return Reply{}, false, false, ctx.Err()
			case <-timer.C:
			}
		}
	}

	var stopHeartbeat chan struct{}
	var heartbeatDone chan struct{}
	releaseLease := func() {
		if stopHeartbeat != nil {
			close(stopHeartbeat)
			<-heartbeatDone
			stopHeartbeat = nil
		}
		if lease != nil {
			_ = lease.Release()
			lease = nil
		}
	}
	defer releaseLease()

	if lease != nil {
		interval := max(time.Millisecond, r.leaseTTL/3)
		stopHeartbeat = make(chan struct{})
		heartbeatDone = make(chan struct{})
		lh := lease
		ttl := r.leaseTTL
		stopCh := stopHeartbeat
		doneCh := heartbeatDone
		go func() {
			defer close(doneCh)
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-stopCh:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
					_ = lh.Renew(ttl)
				}
			}
		}()
	}

	// Double-check Store after acquiring in-process/cross-process leadership.
	if r.cfg.Store != nil {
		entry, hit, lerr := r.cfg.Store.Lookup(ctx, ns, key)
		if lerr != nil {
			return Reply{}, false, false, lerr
		}
		if hit {
			decoded, derr := r.decodeStoreHit(entry)
			return decoded, true, true, derr
		}
	}

	prep, err := r.cfg.Prepare(ctx, call)
	if err != nil {
		return Reply{}, false, false, err
	}
	outReply := cloneReply(prep.Reply)

	if r.cfg.Store == nil || (outReply.Completeness == CompletenessUnavailable && len(prep.Payload) == 0) {
		return outReply, false, false, nil
	}

	payload := slices.Clone(prep.Payload)
	if len(payload) == 0 {
		payload, err = marshalExactReplyJSON(outReply)
		if err != nil {
			return Reply{}, false, false, err
		}
	}
	digest := prep.Digest
	if digest == "" {
		if d, derr := CanonicalJSONDigest(payload); derr == nil {
			digest = d
		} else {
			sum := sha256.Sum256(payload)
			digest = hex.EncodeToString(sum[:])
		}
	}

	putErr := r.cfg.Store.Put(ctx, ns, key, StoreEntry{
		Namespace: ns,
		Key:       key,
		Digest:    digest,
		Payload:   payload,
		Meta:      maps.Clone(prep.Meta),
	})
	if putErr == nil {
		if outReply.CacheEntryID == "" {
			outReply.CacheEntryID = digest
		}
		return outReply, false, true, nil
	}
	if errors.Is(putErr, ErrStoreConflict) {
		winner, hit, lerr := r.cfg.Store.Lookup(ctx, ns, key)
		if lerr != nil {
			return Reply{}, false, false, lerr
		}
		if hit {
			decoded, derr := r.decodeStoreHit(winner)
			return decoded, true, true, derr
		}
		return Reply{
			Content:          []ContentBlock{TextContent("tool result revoked")},
			Completeness:     CompletenessUnavailable,
			UnavailableCause: "store-revoked",
			IsError:          true,
		}, false, false, nil
	}
	return Reply{}, false, false, putErr
}

// Close cancels non-detached in-flight preparations, waits up to ctx for flights
// to finish, and invokes SingleFlightConfig.Close when configured.
func (r *SingleFlightResolver) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()

	r.closeCancel()

	done := make(chan struct{})
	go func() {
		r.flightsWG.Wait()
		close(done)
	}()

	var waitErr error
	select {
	case <-done:
	case <-ctx.Done():
		waitErr = ctx.Err()
	}

	if r.cfg.Close != nil {
		if closeErr := r.cfg.Close(ctx); closeErr != nil && waitErr == nil {
			waitErr = closeErr
		}
	}
	return waitErr
}
