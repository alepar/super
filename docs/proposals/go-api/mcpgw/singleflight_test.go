package mcpgw_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw/fsstore"
)

func TestSingleFlightHelperProcess(t *testing.T) {
	mode := os.Getenv("MCPGW_SF_HELPER_MODE")
	if mode == "" {
		return
	}
	storeDir := os.Getenv("MCPGW_SF_STORE_DIR")
	readyFile := os.Getenv("MCPGW_SF_READY_FILE")
	store, err := fsstore.Open(storeDir)
	if err != nil {
		os.Exit(2)
	}
	switch mode {
	case "crash-while-holding-lease":
		sf, err := mcpgw.NewSingleFlightResolver(mcpgw.SingleFlightConfig{
			Catalog: func(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) { return nil, nil },
			Store:   store,
			Leases:  store,
			Namespace: func(mcpgw.Call) (string, error) {
				return "prep-v1", nil
			},
			Key: func(c mcpgw.Call) (string, bool, error) {
				return c.Tool + ":" + c.ArgsDigest, true, nil
			},
			LeaseTTL: 30 * time.Second,
			Prepare: func(context.Context, mcpgw.Call) (mcpgw.PreparedEntry, error) {
				_ = os.WriteFile(readyFile, []byte("locked\n"), 0o600)
				time.Sleep(150 * time.Millisecond)
				os.Exit(1) // Abrupt leader crash while holding flock with ~30s TTL remaining!
				return mcpgw.PreparedEntry{}, nil
			},
		})
		if err != nil {
			os.Exit(3)
		}
		_, _ = sf.Resolve(context.Background(), mcpgw.Call{
			Tool:       "snapshot",
			ArgsDigest: "k-crash",
		})
		os.Exit(0)
	}
}

func TestSingleFlightResolverCoalescingCancellationTombstoneAndCrashTakeover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	storeDir := filepath.Join(t.TempDir(), "sf-store")
	store, err := fsstore.Open(storeDir)
	if err != nil {
		t.Fatalf("fsstore.Open: %v", err)
	}

	var prepareCalls atomic.Int32
	prepStarted := make(chan struct{})
	releasePrep := make(chan struct{})

	sf, err := mcpgw.NewSingleFlightResolver(mcpgw.SingleFlightConfig{
		Catalog: func(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
			return []mcpgw.Server{{Name: "prep"}}, nil
		},
		Store:  store,
		Leases: store,
		Namespace: func(mcpgw.Call) (string, error) {
			return "prep-v1", nil
		},
		Key: func(c mcpgw.Call) (string, bool, error) {
			if c.Tool == "uncached" {
				return "", false, nil
			}
			return c.Tool + ":" + c.ArgsDigest, true, nil
		},
		Prepare: func(pctx context.Context, c mcpgw.Call) (mcpgw.PreparedEntry, error) {
			n := prepareCalls.Add(1)
			if c.ArgsDigest == "burst" && n == 1 {
				close(prepStarted)
				select {
				case <-releasePrep:
				case <-pctx.Done():
					return mcpgw.PreparedEntry{}, pctx.Err()
				}
			}
			return mcpgw.PreparedEntry{
				Reply: mcpgw.Reply{
					Content:           []mcpgw.ContentBlock{mcpgw.TextContent("prepared <exact> & ok")},
					StructuredContent: json.RawMessage(`{"status":"ready"}`),
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSingleFlightResolver: %v", err)
	}
	t.Cleanup(func() { _ = sf.Close(context.Background()) })

	// 1. 6 concurrent callers + 1 early-cancelling waiter share a single Prepare invocation.
	const callers = 6
	var wg sync.WaitGroup
	replies := make([]mcpgw.Reply, callers)
	errs := make([]error, callers)

	cancelWaiterCtx, cancelWaiter := context.WithCancel(ctx)
	cancelWaiterDone := make(chan error, 1)
	go func() {
		_, werr := sf.Resolve(cancelWaiterCtx, mcpgw.Call{Tool: "build", ArgsDigest: "burst"})
		cancelWaiterDone <- werr
	}()
	<-prepStarted

	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			replies[idx], errs[idx] = sf.Resolve(ctx, mcpgw.Call{Tool: "build", ArgsDigest: "burst"})
		}(i)
	}
	time.Sleep(25 * time.Millisecond)

	// Cancelling one waiter while 6 others remain must NOT cancel the shared flight!
	cancelWaiter()
	if werr := <-cancelWaiterDone; !errors.Is(werr, context.Canceled) {
		t.Fatalf("cancelled waiter err = %v, want context.Canceled", werr)
	}

	close(releasePrep)
	wg.Wait()

	if got := prepareCalls.Load(); got != 1 {
		t.Fatalf("Prepare called %d times across burst, want 1", got)
	}
	hits, misses := 0, 0
	for i, rep := range replies {
		if errs[i] != nil {
			t.Fatalf("caller %d err: %v", i, errs[i])
		}
		if len(rep.Content) != 1 || rep.Content[0].Text != "prepared <exact> & ok" || rep.CacheEntryID == "" {
			t.Fatalf("caller %d reply = %+v", i, rep)
		}
		if rep.CacheHit {
			hits++
		} else {
			misses++
		}
	}
	if misses != 1 || hits != callers-1 {
		t.Fatalf("burst CacheHit accounting: hits=%d misses=%d, want hits=%d misses=1", hits, misses, callers-1)
	}

	// Subsequent call hits Store without invoking Prepare again.
	cachedRep, err := sf.Resolve(ctx, mcpgw.Call{Tool: "build", ArgsDigest: "burst"})
	if err != nil || !cachedRep.CacheHit || prepareCalls.Load() != 1 {
		t.Fatalf("cached Lookup = (%+v, %v), prepareCalls=%d", cachedRep, err, prepareCalls.Load())
	}

	// 2. Revoked tombstone key returns UnavailableCause: "store-revoked" without silently resurrecting.
	if err := store.Revoke(ctx, "prep-v1", "build:revoked-key", "invalidated"); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	revRep, err := sf.Resolve(ctx, mcpgw.Call{Tool: "build", ArgsDigest: "revoked-key"})
	if err != nil {
		t.Fatalf("Resolve(revoked-key) err: %v", err)
	}
	if !revRep.IsError || revRep.Completeness != mcpgw.CompletenessUnavailable || revRep.UnavailableCause != "store-revoked" {
		t.Fatalf("Resolve(revoked-key) = %+v, want UnavailableCause=store-revoked", revRep)
	}

	// 3. Cross-process leader crash recovery: subprocess acquires 30s lease and exits abruptly (os.Exit(1));
	// waiting local SingleFlightResolver reclaims the kernel flock immediately (well under 5s) and finishes!
	readyFile := filepath.Join(t.TempDir(), "leader-locked")
	cmd := exec.Command(os.Args[0], "-test.run=^TestSingleFlightHelperProcess$")
	cmd.Env = append(os.Environ(),
		"MCPGW_SF_HELPER_MODE=crash-while-holding-lease",
		"MCPGW_SF_STORE_DIR="+storeDir,
		"MCPGW_SF_READY_FILE="+readyFile,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start crash helper: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for subprocess leader to acquire lease")
		}
		time.Sleep(10 * time.Millisecond)
	}

	var takeoverPreps atomic.Int32
	sfFollower, err := mcpgw.NewSingleFlightResolver(mcpgw.SingleFlightConfig{
		Catalog: func(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
			return []mcpgw.Server{{Name: "prep"}}, nil
		},
		Store:  store,
		Leases: store,
		Namespace: func(mcpgw.Call) (string, error) {
			return "prep-v1", nil
		},
		Key: func(c mcpgw.Call) (string, bool, error) {
			return c.Tool + ":" + c.ArgsDigest, true, nil
		},
		LeaseTTL:     30 * time.Second,
		PollInterval: 20 * time.Millisecond,
		Prepare: func(context.Context, mcpgw.Call) (mcpgw.PreparedEntry, error) {
			takeoverPreps.Add(1)
			return mcpgw.PreparedEntry{
				Reply: mcpgw.Reply{
					Content: []mcpgw.ContentBlock{mcpgw.TextContent("recovered-after-leader-crash")},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSingleFlightResolver(follower): %v", err)
	}
	t.Cleanup(func() { _ = sfFollower.Close(context.Background()) })

	startTakeover := time.Now()
	takeoverRep, err := sfFollower.Resolve(ctx, mcpgw.Call{Tool: "snapshot", ArgsDigest: "k-crash"})
	elapsed := time.Since(startTakeover)
	_ = cmd.Wait()

	if err != nil {
		t.Fatalf("follower takeover Resolve err: %v", err)
	}
	if len(takeoverRep.Content) != 1 || takeoverRep.Content[0].Text != "recovered-after-leader-crash" {
		t.Fatalf("follower takeover reply = %+v", takeoverRep)
	}
	if takeoverPreps.Load() != 1 {
		t.Fatalf("takeoverPreps = %d, want 1", takeoverPreps.Load())
	}
	// Lease TTL was 30s, so completion in < 5s proves OS flock release recovered immediately without waiting out TTL.
	if elapsed > 5*time.Second {
		t.Fatalf("crash takeover took %v, expected immediate OS flock release << 30s TTL", elapsed)
	}
}
