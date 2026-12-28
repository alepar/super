// Package mcpgw provides standalone loopback MCP Streamable HTTP gateway domain
// types, catalog canonicalization, receipt persistence, and resolver interfaces.
// It has zero dependencies on wf or harness.
package mcpgw

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"
)

// RunLink identifies an upstream run, launch, or gateway tool call that
// triggered a nested or linked workflow run.
type RunLink struct {
	RunID    string `json:"runId,omitempty"`
	DefName  string `json:"defName,omitempty"`
	Unit     string `json:"unit,omitempty"`
	Instance string `json:"instance,omitempty"`
	State    string `json:"state,omitempty"`
	Attempt  int    `json:"attempt,omitempty"`
	LaunchID string `json:"launchId,omitempty"`
	CallID   string `json:"callId,omitempty"`
	Server   string `json:"server,omitempty"`
	Tool     string `json:"tool,omitempty"`
}

// Clone returns a shallow copy of r, or nil when r is nil.
func (r *RunLink) Clone() *RunLink {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

// RunRef describes a workflow run opening an MCP gateway session.
type RunRef struct {
	RunID      string            `json:"runId"`
	DefName    string            `json:"defName,omitempty"`
	Workspace  string            `json:"workspace,omitempty"`
	StateDir   string            `json:"stateDir,omitempty"`
	RunDir     string            `json:"runDir,omitempty"`
	Required   bool              `json:"required,omitempty"`
	Binding    json.RawMessage   `json:"binding,omitempty"`
	ParentLink *RunLink          `json:"parentLink,omitempty"`
	Tags       map[string]string `json:"tags,omitempty"`
	ProofSeed  string            `json:"proofSeed,omitempty"`
}

// LaunchMeta carries trusted engine-supplied metadata for one registered
// headless launch.
type LaunchMeta struct {
	LaunchID   string            `json:"launchId"`
	RunID      string            `json:"runId,omitempty"`
	Unit       string            `json:"unit,omitempty"`
	Instance   string            `json:"instance,omitempty"`
	State      string            `json:"state,omitempty"`
	Attempt    int               `json:"attempt,omitempty"`
	Claim      string            `json:"claim,omitempty"`
	Labels     []string          `json:"labels,omitempty"`
	Harness    string            `json:"harness,omitempty"`
	Model      string            `json:"model,omitempty"`
	IsSeed     bool              `json:"isSeed,omitempty"`
	IsFork     bool              `json:"isFork,omitempty"`
	IsResume   bool              `json:"isResume,omitempty"`
	Ephemeral  bool              `json:"ephemeral,omitempty"`
	Writable   bool              `json:"writable,omitempty"`
	ParentLink *RunLink          `json:"parentLink,omitempty"`
	Tags       map[string]string `json:"tags,omitempty"`
	ProofSeed  string            `json:"proofSeed,omitempty"`
}

// Clone returns a deep copy of m.
func (m LaunchMeta) Clone() LaunchMeta {
	cp := m
	cp.Labels = slices.Clone(m.Labels)
	cp.ParentLink = m.ParentLink.Clone()
	cp.Tags = maps.Clone(m.Tags)
	return cp
}

// Server describes one virtual or proxied MCP server advertised by a Resolver.
// Bridge-seed launches (LaunchMeta.IsSeed) always deny tools/call unconditionally
// without altering tools/list or CatalogDigest.
type Server struct {
	Name         string `json:"name"`
	Version      string `json:"version,omitempty"`
	Instructions string `json:"instructions,omitempty"`
	// PageSize overrides the server-wide tools/list pagination slice size for
	// this Server when > 0 (<= 0 falls back to ServerConfig.PageSize). Excluded
	// from CatalogDigest so transport slice sizing never perturbs prompt caches.
	PageSize int    `json:"pageSize,omitempty"`
	Tools    []Tool `json:"tools,omitempty"`
}

// Tool describes one MCP tool advertised on a Server.
type Tool struct {
	Name         string          `json:"name"`
	Title        string          `json:"title,omitempty"`
	Description  string          `json:"description,omitempty"`
	InputSchema  json.RawMessage `json:"inputSchema"`
	OutputSchema json.RawMessage `json:"outputSchema,omitempty"`
	Annotations  json.RawMessage `json:"annotations,omitempty"`
	Meta         json.RawMessage `json:"_meta,omitempty"`
}

// Completeness classifies whether a tool Reply fulfilled its request completely.
type Completeness string

const (
	CompletenessComplete    Completeness = "complete"
	CompletenessPartial     Completeness = "partial"
	CompletenessUnavailable Completeness = "unavailable"
)

// ContentBlock is one MCP 2025-06-18 CallToolResult content item.
type ContentBlock struct {
	Type        string          `json:"type"`
	Text        string          `json:"text,omitempty"`
	MIMEType    string          `json:"mimeType,omitempty"`
	Data        string          `json:"data,omitempty"`
	URI         string          `json:"uri,omitempty"`
	Resource    json.RawMessage `json:"resource,omitempty"`
	Annotations json.RawMessage `json:"annotations,omitempty"`
	Name        string          `json:"name,omitempty"`
	Title       string          `json:"title,omitempty"`
	Description string          `json:"description,omitempty"`
	Size        *int64          `json:"size,omitempty"`
	Meta        json.RawMessage `json:"_meta,omitempty"`
}

type contentBlockTextWire struct {
	Type        string          `json:"type"`
	Text        string          `json:"text"`
	MIMEType    string          `json:"mimeType,omitempty"`
	Data        string          `json:"data,omitempty"`
	URI         string          `json:"uri,omitempty"`
	Resource    json.RawMessage `json:"resource,omitempty"`
	Annotations json.RawMessage `json:"annotations,omitempty"`
	Name        string          `json:"name,omitempty"`
	Title       string          `json:"title,omitempty"`
	Description string          `json:"description,omitempty"`
	Size        *int64          `json:"size,omitempty"`
	Meta        json.RawMessage `json:"_meta,omitempty"`
}

type contentBlockOtherWire struct {
	Type        string          `json:"type"`
	Text        string          `json:"text,omitempty"`
	MIMEType    string          `json:"mimeType,omitempty"`
	Data        string          `json:"data,omitempty"`
	URI         string          `json:"uri,omitempty"`
	Resource    json.RawMessage `json:"resource,omitempty"`
	Annotations json.RawMessage `json:"annotations,omitempty"`
	Name        string          `json:"name,omitempty"`
	Title       string          `json:"title,omitempty"`
	Description string          `json:"description,omitempty"`
	Size        *int64          `json:"size,omitempty"`
	Meta        json.RawMessage `json:"_meta,omitempty"`
}

// MarshalJSON always emits the required MCP "text" field on text ContentBlocks
// even when Text is "".
func (b ContentBlock) MarshalJSON() ([]byte, error) {
	if b.Type == "text" {
		return json.Marshal(contentBlockTextWire(b))
	}
	return json.Marshal(contentBlockOtherWire(b))
}

// TextContent constructs a text ContentBlock.
func TextContent(text string) ContentBlock {
	return ContentBlock{Type: "text", Text: text}
}

// Call is one authorized MCP tools/call invocation dispatched to Resolver.Resolve.
type Call struct {
	CallID     string          `json:"callId"`
	SessionID  string          `json:"sessionId,omitempty"`
	Launch     LaunchMeta      `json:"launch"`
	Server     string          `json:"server"`
	Tool       string          `json:"tool"`
	Arguments  json.RawMessage `json:"arguments,omitempty"`
	ArgsDigest string          `json:"argsDigest"`
	StartedAt  time.Time       `json:"startedAt,omitzero"`
}

// Reply is the structured result returned by Resolver.Resolve.
// ResultMeta is forwarded as the client-visible MCP wire result "_meta" object,
// whereas Meta, UnavailableCause, CacheHit, and CacheEntryID are recorded
// privately in CallReceipt and never transmitted to the MCP client.
type Reply struct {
	Content           []ContentBlock    `json:"content,omitempty"`
	StructuredContent json.RawMessage   `json:"structuredContent,omitempty"`
	ResultMeta        json.RawMessage   `json:"resultMeta,omitempty"`
	IsError           bool              `json:"isError,omitempty"`
	Completeness      Completeness      `json:"completeness,omitempty"`
	UnavailableCause  string            `json:"unavailableCause,omitempty"`
	CacheHit          bool              `json:"cacheHit,omitempty"`
	CacheEntryID      string            `json:"cacheEntryId,omitempty"`
	Meta              map[string]string `json:"meta,omitempty"`
}

// InventoryStatus tracks tools/list pagination verification per (LaunchID, Server).
type InventoryStatus string

const (
	InventoryPending    InventoryStatus = "pending"
	InventoryIncomplete InventoryStatus = "incomplete"
	InventoryVerified   InventoryStatus = "verified"
	InventoryCorrupt    InventoryStatus = "corrupt"
)

// InventoryReceipt records the tools/list discovery state for one (LaunchID, Server).
type InventoryReceipt struct {
	RunID          string          `json:"runId,omitempty"`
	LaunchID       string          `json:"launchId"`
	Server         string          `json:"server"`
	SessionID      string          `json:"sessionId,omitempty"`
	CatalogDigest  string          `json:"catalogDigest"`
	ToolCount      int             `json:"toolCount,omitempty"`
	PagesServed    int             `json:"pagesServed,omitempty"`
	Status         InventoryStatus `json:"status"`
	Detail         string          `json:"detail,omitempty"`
	InventoryProof string          `json:"inventoryProof,omitempty"`
	UpdatedAt      time.Time       `json:"updatedAt,omitzero"`
	CompletedAt    time.Time       `json:"completedAt,omitzero"`
}

// CallStatus classifies the gateway-side outcome of one tools/call request.
type CallStatus string

const (
	CallStatusOK            CallStatus = "ok"
	CallStatusToolError     CallStatus = "tool_error"
	CallStatusDenied        CallStatus = "denied"
	CallStatusUnavailable   CallStatus = "unavailable"
	CallStatusCancelled     CallStatus = "cancelled"
	CallStatusTimedOut      CallStatus = "timed_out"
	CallStatusResolverError CallStatus = "resolver_error"
)

// CancelSource classifies why an in-flight tools/call invocation ended in
// timeout or cancellation.
type CancelSource string

const (
	CancelSourceServerTimeout    CancelSource = "server_timeout"
	CancelSourceProtocolCancel   CancelSource = "protocol_cancel"
	CancelSourceClientDisconnect CancelSource = "client_disconnect"
	CancelSourceLaunchRevoked    CancelSource = "launch_revoked"
	CancelSourceServerShutdown   CancelSource = "server_shutdown"
)

// CallReceipt records the gateway-side audit receipt for one tools/call invocation.
type CallReceipt struct {
	CallID           string            `json:"callId"`
	RunID            string            `json:"runId,omitempty"`
	LaunchID         string            `json:"launchId"`
	SessionID        string            `json:"sessionId,omitempty"`
	Server           string            `json:"server"`
	Tool             string            `json:"tool"`
	ArgsDigest       string            `json:"argsDigest,omitempty"`
	ReplyDigest      string            `json:"replyDigest,omitempty"`
	Status           CallStatus        `json:"status"`
	CancelSource     CancelSource      `json:"cancelSource,omitempty"`
	CancelReason     string            `json:"cancelReason,omitempty"`
	IsError          bool              `json:"isError,omitempty"`
	Completeness     Completeness      `json:"completeness,omitempty"`
	UnavailableCause string            `json:"unavailableCause,omitempty"`
	CacheHit         bool              `json:"cacheHit,omitempty"`
	CacheEntryID     string            `json:"cacheEntryId,omitempty"`
	StartedAt        time.Time         `json:"startedAt,omitzero"`
	CompletedAt      time.Time         `json:"completedAt,omitzero"`
	DurationMS       int64             `json:"durationMs,omitempty"`
	Meta             map[string]string `json:"meta,omitempty"`
}

// DeliveryReceipt records the post-commit HTTP wire write outcome for one
// tools/call response, preserving commit-before-write CallReceipt durability.
type DeliveryReceipt struct {
	CallID      string    `json:"callId"`
	RunID       string    `json:"runId,omitempty"`
	LaunchID    string    `json:"launchId"`
	WireBytes   int       `json:"wireBytes,omitempty"`
	WireSHA256  string    `json:"wireSha256,omitempty"`
	WriteOK     bool      `json:"writeOk"`
	WriteError  string    `json:"writeError,omitempty"`
	DeliveredAt time.Time `json:"deliveredAt,omitzero"`
}

// ReceiptRedaction controls optional redaction of private resolver metadata and
// argument/reply digests in persisted CallReceipts.
type ReceiptRedaction struct {
	OmitPrivateMeta bool `json:"omitPrivateMeta,omitempty"`
	OmitDigests     bool `json:"omitDigests,omitempty"`
}

// ToolFilter carries per-launch tool allow and disallow rules.
type ToolFilter struct {
	AllowedTools    []string `json:"allowedTools,omitempty"`
	DisallowedTools []string `json:"disallowedTools,omitempty"`
}

// Hooks receives synchronous gateway lifecycle and receipt persistence callbacks.
// Non-nil errors from OnInventory or OnCallComplete propagate as receipt persistence failures.
// OnCallDelivered runs immediately after writing the HTTP response onto the wire.
type Hooks struct {
	OnInventory     func(InventoryReceipt) error
	OnCallComplete  func(CallReceipt) error
	OnCallDelivered func(DeliveryReceipt) error
	OnLaunchRevoked func(launchID, reason string)
}

// LaunchRegistration is returned by RegisterLaunch with the launch's minted
// credentials, gateway instance identity, canonical catalog digest, and
// per-server loopback HTTP URLs.
type LaunchRegistration struct {
	LaunchID      string            `json:"launchId"`
	InstanceID    string            `json:"instanceId,omitempty"`
	LiveAddr      string            `json:"liveAddr,omitempty"`
	Token         string            `json:"token,omitempty"`
	CatalogDigest string            `json:"catalogDigest"`
	Servers       []string          `json:"servers,omitempty"`
	ServerURLs    map[string]string `json:"serverUrls,omitempty"`
}

// GatewayHealth summarizes the live run and launch state of a gateway host.
type GatewayHealth struct {
	InstanceID      string   `json:"instanceId,omitempty"`
	RunOpen         bool     `json:"runOpen"`
	ActiveLaunches  int      `json:"activeLaunches"`
	ActiveLaunchIDs []string `json:"activeLaunchIds,omitempty"`
	CallTimeoutMS   int64    `json:"callTimeoutMs,omitempty"`
}

// LiveProbeResponse is returned by loopback GET /_live?launchId=<id>&instanceId=<iid>
// without exposing tokens, bindings, or active launch lists.
type LiveProbeResponse struct {
	Live       bool   `json:"live"`
	InstanceID string `json:"instanceId,omitempty"`
}

// StoreEntry is one content-addressed record persisted in a Store.
type StoreEntry struct {
	Namespace string            `json:"namespace,omitempty"`
	Key       string            `json:"key,omitempty"`
	Digest    string            `json:"digest"`
	Payload   json.RawMessage   `json:"payload,omitempty"`
	CreatedAt time.Time         `json:"createdAt,omitzero"`
	Revoked   bool              `json:"revoked,omitempty"`
	RevokedAt time.Time         `json:"revokedAt,omitzero"`
	Meta      map[string]string `json:"meta,omitempty"`
}

// Store is an optional content-addressed persistence backend for resolvers.
// Revoke records permanent anti-resurrection tombstones so a revoked key cannot
// silently serve or accept values again; replacing a revoked answer uses a
// versioned namespace (such as "snapshots-v2") or a generation-versioned key.
type Store interface {
	Lookup(ctx context.Context, namespace, key string) (StoreEntry, bool, error)
	Put(ctx context.Context, namespace, key string, entry StoreEntry) error
	Revoke(ctx context.Context, namespace, key, reason string) error
}
