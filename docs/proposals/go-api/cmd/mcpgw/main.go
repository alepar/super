// Command mcpgw is a standalone loopback MCP Streamable HTTP trial gateway CLI
// with zero dependencies on wf or harness.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw/fsstore"
)

const trialStoreNamespace = "trial"

type trialResolver struct {
	servers []mcpgw.Server
	store   mcpgw.Store
}

func (r *trialResolver) Catalog(_ context.Context, _ mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
	return slices.Clone(r.servers), nil
}

func (r *trialResolver) Resolve(ctx context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
	storeKey := call.Server + "/" + call.Tool + "/" + call.ArgsDigest
	if r.store != nil {
		if entry, ok, err := r.store.Lookup(ctx, trialStoreNamespace, storeKey); err == nil && ok {
			var cached mcpgw.Reply
			if json.Unmarshal(entry.Payload, &cached) == nil {
				cached.CacheHit = true
				cached.CacheEntryID = entry.Digest
				return cached, nil
			}
		}
	}

	var reply mcpgw.Reply
	switch call.Tool {
	case "ping":
		reply = mcpgw.Reply{
			Content:      []mcpgw.ContentBlock{mcpgw.TextContent("pong")},
			Completeness: mcpgw.CompletenessComplete,
		}
	default:
		echoPayload, err := json.Marshal(struct {
			Server    string          `json:"server"`
			Tool      string          `json:"tool"`
			Arguments json.RawMessage `json:"arguments"`
		}{
			Server:    call.Server,
			Tool:      call.Tool,
			Arguments: call.Arguments,
		})
		if err != nil {
			return mcpgw.Reply{}, err
		}
		reply = mcpgw.Reply{
			Content:      []mcpgw.ContentBlock{mcpgw.TextContent(string(echoPayload))},
			Completeness: mcpgw.CompletenessComplete,
		}
	}

	if r.store != nil {
		if raw, err := json.Marshal(reply); err == nil {
			if digest, err := mcpgw.CanonicalJSONDigest(raw); err == nil {
				_ = r.store.Put(ctx, trialStoreNamespace, storeKey, mcpgw.StoreEntry{
					Digest:  digest,
					Payload: raw,
				})
			}
		}
	}
	return reply, nil
}

func (r *trialResolver) Close(_ context.Context) error { return nil }

func defaultTrialCatalog() []mcpgw.Server {
	return []mcpgw.Server{
		{
			Name:         "trial",
			Version:      "1.0.0",
			Instructions: "standalone mcpgw trial server",
			Tools: []mcpgw.Tool{
				{
					Name:        "echo",
					Description: "echoes the supplied JSON arguments",
					InputSchema: json.RawMessage(`{"type":"object","properties":{"msg":{"type":"string"}}}`),
				},
				{
					Name:        "ping",
					Description: "returns pong",
					InputSchema: json.RawMessage(`{"type":"object"}`),
				},
			},
		},
	}
}

func loadCatalogFile(path string) ([]mcpgw.Server, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("empty catalog file")
	}
	if trimmed[0] == '[' {
		var servers []mcpgw.Server
		if err := json.Unmarshal(trimmed, &servers); err != nil {
			return nil, err
		}
		return servers, nil
	}
	var wrapper struct {
		Servers []mcpgw.Server `json:"servers"`
	}
	if err := json.Unmarshal(trimmed, &wrapper); err != nil {
		return nil, err
	}
	return wrapper.Servers, nil
}

func runCLI(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("mcpgw", flag.ContinueOnError)
	fs.SetOutput(stderr)

	listenAddr := fs.String("listen", "127.0.0.1:0", "loopback TCP listen address")
	catalogPath := fs.String("catalog", "", "path to JSON catalog file ([]Server or {\"servers\": [...]})")
	storeDir := fs.String("store-dir", "", "optional fsstore directory for content-addressed caching")
	receiptsPath := fs.String("receipts", "", "optional JSONL receipt log path")
	redactReceipts := fs.String("redact-receipts", form.MCPReceiptRedactionNone, "receipt redaction level (none, private, all)")
	pageSize := fs.Int("page-size", 0, "tools/list pagination slice size (0 serves all tools in one page)")
	maxBodyBytes := fs.Int64("max-body-bytes", 16<<20, "maximum HTTP JSON-RPC request body bytes")
	callTimeout := fs.Duration("call-timeout", 0, "optional per-call timeout")
	launchID := fs.String("launch-id", "trial-1", "trial launch ID registered on startup")
	isSeed := fs.Bool("is-seed", false, "register trial launch as a read-only bridge seed")
	printLaunchJSON := fs.Bool("print-launch-json", false, "print LaunchRegistration JSON to stdout once listening")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "mcpgw: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	if *pageSize < 0 {
		fmt.Fprintf(stderr, "mcpgw: --page-size must be >= 0 (0 serves all tools in one page), got %d\n", *pageSize)
		return 2
	}
	if *maxBodyBytes < 0 {
		fmt.Fprintf(stderr, "mcpgw: --max-body-bytes must be >= 0 (0 uses default 16777216 bytes), got %d\n", *maxBodyBytes)
		return 2
	}
	if *callTimeout < 0 {
		fmt.Fprintf(stderr, "mcpgw: --call-timeout must be >= 0 (0 disables per-call timeout), got %s\n", *callTimeout)
		return 2
	}
	omitPrivateMeta, omitDigests, err := form.ParseMCPReceiptRedaction(*redactReceipts)
	if err != nil {
		fmt.Fprintf(stderr, "mcpgw: invalid --redact-receipts: %v\n", err)
		return 2
	}

	servers := defaultTrialCatalog()
	if *catalogPath != "" {
		loaded, err := loadCatalogFile(*catalogPath)
		if err != nil {
			fmt.Fprintf(stderr, "mcpgw: load catalog %q: %v\n", *catalogPath, err)
			return 2
		}
		servers = loaded
	}

	var store mcpgw.Store
	if *storeDir != "" {
		opened, err := fsstore.Open(*storeDir)
		if err != nil {
			fmt.Fprintf(stderr, "mcpgw: open store %q: %v\n", *storeDir, err)
			return 2
		}
		store = opened
	}

	var rlog *mcpgw.ReceiptLog
	if *receiptsPath != "" {
		openedLog, err := mcpgw.OpenReceiptLog(*receiptsPath)
		if err != nil {
			fmt.Fprintf(stderr, "mcpgw: open receipt log %q: %v\n", *receiptsPath, err)
			return 2
		}
		rlog = openedLog
		defer func() {
			_ = rlog.Close()
		}()
	}

	opts := []mcpgw.ServerOption{
		mcpgw.WithListenAddr(*listenAddr),
		mcpgw.WithPageSize(*pageSize),
		mcpgw.WithMaxBodyBytes(*maxBodyBytes),
		mcpgw.WithLogger(func(format string, a ...any) {
			fmt.Fprintf(stderr, format+"\n", a...)
		}),
	}
	if *callTimeout > 0 {
		opts = append(opts, mcpgw.WithCallTimeout(*callTimeout))
	}
	if omitPrivateMeta || omitDigests {
		opts = append(opts, mcpgw.WithReceiptRedaction(mcpgw.ReceiptRedaction{
			OmitPrivateMeta: omitPrivateMeta,
			OmitDigests:     omitDigests,
		}))
	}
	if rlog != nil {
		opts = append(opts, mcpgw.WithHooks(rlog.Hooks()))
	}

	srv, err := mcpgw.NewServer(&trialResolver{servers: servers, store: store}, opts...)
	if err != nil {
		fmt.Fprintf(stderr, "mcpgw: %v\n", err)
		return 2
	}
	if err := srv.Start(ctx); err != nil {
		fmt.Fprintf(stderr, "mcpgw: start: %v\n", err)
		return 1
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Close(shutCtx)
	}()

	reg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{
		LaunchID: *launchID,
		RunID:    "trial-run",
		Unit:     "trial",
		Attempt:  1,
		IsSeed:   *isSeed,
	}, mcpgw.ToolFilter{})
	if err != nil {
		fmt.Fprintf(stderr, "mcpgw: register launch: %v\n", err)
		return 1
	}

	if *printLaunchJSON {
		raw, err := json.Marshal(reg)
		if err != nil {
			fmt.Fprintf(stderr, "mcpgw: encode registration: %v\n", err)
			return 1
		}
		_, _ = fmt.Fprintln(stdout, string(raw))
	} else {
		_, _ = fmt.Fprintf(stderr, "mcpgw listening on http://%s (launch %s; pass --print-launch-json for authenticated serverUrls)\n", srv.Addr(), reg.LaunchID)
	}

	<-ctx.Done()
	return 0
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(runCLI(ctx, os.Args[1:], os.Stdout, os.Stderr))
}
