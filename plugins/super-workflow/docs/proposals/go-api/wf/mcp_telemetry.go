package wf

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/internal/safefs"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

// ClientDeliveryState classifies observable two-state MCP tool-call delivery
// correlation between gateway receipts and harness stdout streams.
type ClientDeliveryState string

const (
	DeliveryReceived            ClientDeliveryState = "received"
	DeliveryErrored             ClientDeliveryState = "errored"
	DeliveryTimedOut            ClientDeliveryState = "timed_out"
	DeliveryMissingBeforeCommit ClientDeliveryState = "missing_before_commit"
	DeliveryUnobservable        ClientDeliveryState = "unobservable"
)

// CorrelatedMCPCall pairs one gateway CallReceipt with its correlated harness
// stream observation state.
type CorrelatedMCPCall struct {
	Receipt            mcpgw.CallReceipt      `json:"receipt"`
	Delivery           *mcpgw.DeliveryReceipt `json:"delivery,omitempty"`
	Harness            string                 `json:"harness,omitempty"`
	DeliveryState      ClientDeliveryState    `json:"deliveryState"`
	StreamCallID       string                 `json:"streamCallId,omitempty"`
	StreamStatus       string                 `json:"streamStatus,omitempty"`
	StreamSeqIndex     int                    `json:"streamSeqIndex,omitempty"`
	RecoveredByCallID  string                 `json:"recoveredByCallId,omitempty"`
	UnobservableReason string                 `json:"unobservableReason,omitempty"`
	AmbiguousDuplicate bool                   `json:"ambiguousDuplicate,omitempty"`
	GatewayLost        bool                   `json:"gatewayLost,omitempty"`
}

// MCPTelemetrySummary aggregates call counts across statuses, delivery states,
// and harnesses for one run.
type MCPTelemetrySummary struct {
	TotalCalls              int            `json:"totalCalls"`
	ByStatus                map[string]int `json:"byStatus,omitempty"`
	ByDeliveryState         map[string]int `json:"byDeliveryState,omitempty"`
	ByHarness               map[string]int `json:"byHarness,omitempty"`
	RecoveredCount          int            `json:"recoveredCount,omitempty"`
	AmbiguousDuplicateCount int            `json:"ambiguousDuplicateCount,omitempty"`
}

// MCPTelemetryReport is the pure derived two-state MCP delivery telemetry report
// for a workflow run.
type MCPTelemetryReport struct {
	Run               RunID                    `json:"run"`
	TelemetryComplete bool                     `json:"telemetryComplete"`
	GatewayLost       bool                     `json:"gatewayLost,omitempty"`
	IncompleteReasons []string                 `json:"incompleteReasons,omitempty"`
	Inventories       []mcpgw.InventoryReceipt `json:"inventories,omitempty"`
	Calls             []CorrelatedMCPCall      `json:"calls,omitempty"`
	Summary           MCPTelemetrySummary      `json:"summary"`
}

func mcpGatewayReceiptsPath(runDir string) string {
	return filepath.Join(runDir, "mcpgw", "receipts.jsonl")
}

func (e *Engine) configuredMCPGatewayReceiptsDir() string {
	if e == nil {
		return ""
	}
	if e.opts.MCPGatewayReceiptsDir != "" {
		return e.opts.MCPGatewayReceiptsDir
	}
	if e.opts.MCPGatewayConfig != nil && e.opts.MCPGatewayConfig.ReceiptsDir != "" {
		return e.opts.MCPGatewayConfig.ReceiptsDir
	}
	if e.opts.env != nil {
		if v := e.opts.env(MCPGatewayReceiptsDirVar); v != "" {
			return v
		}
	} else if !e.recordedReplay {
		if v := os.Getenv(MCPGatewayReceiptsDirVar); v != "" {
			return v
		}
	}
	return ""
}

func (e *Engine) mcpGatewayReceiptsPathFor(run RunID, runDir string) (anchorRoot, path string) {
	if dir := e.configuredMCPGatewayReceiptsDir(); dir != "" {
		if !form.IsSafeSinglePathSegment(string(run)) {
			return "", ""
		}
		cleanDir := filepath.Clean(dir)
		return cleanDir, filepath.Join(cleanDir, string(run), "receipts.jsonl")
	}
	if runDir == "" {
		return "", ""
	}
	p := mcpGatewayReceiptsPath(runDir)
	return safefs.AnchorRoot(p, append(e.trustedRoots(run), runDir)...), p
}

func (e *Engine) resolveRunDir(run RunID) string {
	if e == nil {
		return ""
	}
	if e.opts.RunDir != nil {
		if dir := e.opts.RunDir(run); dir != "" {
			return dir
		}
	}
	if dir := journalRunDir(e.j, run); dir != "" {
		return dir
	}
	if e.opts.StateRoot != "" {
		return filepath.Join(e.opts.StateRoot, "runs", string(run))
	}
	return ""
}

func journalRunDir(j Journal, run RunID) string {
	switch x := j.(type) {
	case *fileJournal:
		return x.runDir(run)
	case *rootedJournal:
		if dir := journalRunDir(x.Journal, run); dir != "" {
			return dir
		}
		if x.state != "" {
			return filepath.Join(x.state, "runs", string(run))
		}
	}
	return ""
}

type telemetryLaunch struct {
	launchID          string
	isSeed            bool
	unit              string
	instance          string
	state             string
	attempt           int
	pid               int
	harness           string
	home              string
	session           string
	out               string
	ephemeral         bool
	catalogDigest     string
	servers           []string
	gatewayInstanceID string
	gatewayLost       bool
	startedAt         time.Time
	commitAt          time.Time
}

func mergeStringSet(dst []string, add []string) []string {
	for _, s := range add {
		if s != "" && !slices.Contains(dst, s) {
			dst = append(dst, s)
		}
	}
	return dst
}

func appendIncompleteReason(rep *MCPTelemetryReport, reason string) {
	rep.TelemetryComplete = false
	if reason != "" && !slices.Contains(rep.IncompleteReasons, reason) {
		rep.IncompleteReasons = append(rep.IncompleteReasons, reason)
	}
}

// collectTelemetryLaunches folds immutable journal records into deduplicated
// per-LaunchID launch metadata and commit boundaries.
func collectTelemetryLaunches(recs []JournalRecord) (started *RunStartedData, order []string, byID map[string]*telemetryLaunch) {
	byID = map[string]*telemetryLaunch{}
	openByUnit := map[string][]string{}
	openByInst := map[string][]string{}

	addOpen := func(m map[string][]string, key, lid string) {
		if !slices.Contains(m[key], lid) {
			m[key] = append(m[key], lid)
		}
	}
	removeOpenID := func(m map[string][]string, key, lid string) {
		list := m[key]
		if len(list) == 0 {
			return
		}
		list = slices.DeleteFunc(list, func(x string) bool { return x == lid })
		if len(list) == 0 {
			delete(m, key)
		} else {
			m[key] = list
		}
	}
	closeLaunchWithLoss := func(lid string, at time.Time, lost bool) {
		l := byID[lid]
		if l == nil {
			return
		}
		if lost {
			l.gatewayLost = true
		}
		if l.commitAt.IsZero() && !at.IsZero() {
			l.commitAt = at
		}
		if l.unit != "" {
			removeOpenID(openByUnit, l.unit, lid)
		}
		removeOpenID(openByInst, l.instance, lid)
	}
	closeLaunch := func(lid string, at time.Time) {
		closeLaunchWithLoss(lid, at, false)
	}
	closeByUnitWithLoss := func(unitName, fallbackInst string, at time.Time, lost bool) {
		if unitName != "" {
			if lids := slices.Clone(openByUnit[unitName]); len(lids) > 0 {
				for _, lid := range lids {
					closeLaunchWithLoss(lid, at, lost)
				}
				return
			}
		}
		for _, lid := range slices.Clone(openByInst[fallbackInst]) {
			closeLaunchWithLoss(lid, at, lost)
		}
	}
	closeByInst := func(inst string, at time.Time) {
		for _, lid := range slices.Clone(openByInst[inst]) {
			closeLaunch(lid, at)
		}
	}

	for _, r := range recs {
		switch r.Kind {
		case JournalRunStarted:
			var d RunStartedData
			if len(r.Data) > 0 && json.Unmarshal(r.Data, &d) == nil {
				started = &d
			}
		case JournalHeadlessStarted:
			var d HeadlessStartedData
			if len(r.Data) == 0 || json.Unmarshal(r.Data, &d) != nil || d.LaunchID == "" {
				continue
			}
			existing, seen := byID[d.LaunchID]
			if !seen {
				if d.ResumeOf == "" {
					// A non-resumed launch on the same instance supersedes any unclosed
					// launches from a prior unit or attempt on that instance.
					for _, prevLID := range slices.Clone(openByInst[r.Instance]) {
						prev := byID[prevLID]
						if prev != nil && (prev.unit != d.Name || (r.Attempt > 0 && prev.attempt > 0 && prev.attempt != r.Attempt)) {
							closeLaunch(prevLID, r.At)
						}
					}
				}
				l := &telemetryLaunch{
					launchID:          d.LaunchID,
					unit:              d.Name,
					instance:          r.Instance,
					state:             r.State,
					attempt:           r.Attempt,
					pid:               d.Pid,
					harness:           d.Harness,
					home:              d.Home,
					session:           d.Session,
					out:               d.Out,
					ephemeral:         d.Ephemeral,
					catalogDigest:     d.GatewayCatalogDigest,
					servers:           mergeStringSet(nil, d.GatewayServers),
					gatewayInstanceID: d.GatewayInstanceID,
					startedAt:         r.At,
				}
				byID[d.LaunchID] = l
				order = append(order, d.LaunchID)
				if d.Name != "" {
					addOpen(openByUnit, d.Name, d.LaunchID)
				}
				addOpen(openByInst, r.Instance, d.LaunchID)
				continue
			}
			// Deduplicate dual JournalHeadlessStarted (Pid:0 pre-launch followed
			// by Pid>0 post-start) in place for the same LaunchID.
			existing.unit = cmp.Or(d.Name, existing.unit)
			existing.instance = cmp.Or(r.Instance, existing.instance)
			existing.state = cmp.Or(r.State, existing.state)
			if r.Attempt > 0 {
				existing.attempt = r.Attempt
			}
			if d.Pid > 0 {
				existing.pid = d.Pid
			}
			existing.harness = cmp.Or(d.Harness, existing.harness)
			existing.home = cmp.Or(d.Home, existing.home)
			existing.session = cmp.Or(d.Session, existing.session)
			existing.out = cmp.Or(d.Out, existing.out)
			existing.ephemeral = existing.ephemeral || d.Ephemeral
			existing.catalogDigest = cmp.Or(d.GatewayCatalogDigest, existing.catalogDigest)
			existing.gatewayInstanceID = cmp.Or(d.GatewayInstanceID, existing.gatewayInstanceID)
			existing.servers = mergeStringSet(existing.servers, d.GatewayServers)
			if existing.startedAt.IsZero() && !r.At.IsZero() {
				existing.startedAt = r.At
			}
		case JournalHeadlessSeeded:
			var d HeadlessSeedData
			if len(r.Data) == 0 || json.Unmarshal(r.Data, &d) != nil || d.LaunchID == "" {
				continue
			}
			existing, seen := byID[d.LaunchID]
			if !seen {
				l := &telemetryLaunch{
					launchID:          d.LaunchID,
					isSeed:            true,
					harness:           d.Harness,
					home:              d.Home,
					session:           d.Session,
					out:               d.Out,
					catalogDigest:     d.GatewayCatalogDigest,
					servers:           mergeStringSet(nil, d.GatewayServers),
					gatewayInstanceID: d.GatewayInstanceID,
					startedAt:         r.At,
				}
				if !d.Reserved {
					l.commitAt = r.At
				}
				byID[d.LaunchID] = l
				order = append(order, d.LaunchID)
				continue
			}
			existing.isSeed = true
			existing.harness = cmp.Or(d.Harness, existing.harness)
			existing.home = cmp.Or(d.Home, existing.home)
			existing.session = cmp.Or(d.Session, existing.session)
			existing.out = cmp.Or(d.Out, existing.out)
			existing.catalogDigest = cmp.Or(d.GatewayCatalogDigest, existing.catalogDigest)
			existing.gatewayInstanceID = cmp.Or(d.GatewayInstanceID, existing.gatewayInstanceID)
			existing.servers = mergeStringSet(existing.servers, d.GatewayServers)
			if !d.Reserved && existing.commitAt.IsZero() {
				existing.commitAt = r.At
			}
		case JournalSubmitted:
			closeByInst(r.Instance, r.At)
		case JournalAccepted:
			var d struct {
				Computed bool
			}
			if len(r.Data) > 0 && json.Unmarshal(r.Data, &d) == nil && d.Computed {
				continue
			}
			closeByInst(r.Instance, r.At)
		case JournalRefused, JournalRouteOffCandidates, JournalPromptOffCandidates,
			JournalBackoffScheduled, JournalRetried, JournalTransition:
			closeByInst(r.Instance, r.At)
		case JournalEffectSettled:
			var d struct {
				Applied bool
				Refused json.RawMessage
			}
			if len(r.Data) > 0 && json.Unmarshal(r.Data, &d) == nil && !d.Applied && len(d.Refused) > 0 {
				closeByInst(r.Instance, r.At)
			}
		case JournalAttemptLost, JournalWithdrawn, JournalUnitHeld, JournalLateVote:
			var d struct {
				Name   string
				Cause  string
				Reason string
			}
			if len(r.Data) > 0 {
				_ = json.Unmarshal(r.Data, &d)
			}
			gwLost := (r.Kind == JournalAttemptLost && d.Cause == LostCauseGatewayLost) ||
				(r.Kind == JournalWithdrawn && d.Reason == LostCauseGatewayLost)
			closeByUnitWithLoss(d.Name, r.Instance, r.At, gwLost)
		case JournalChildSettled:
			var d struct {
				ID      string
				Running bool
			}
			if len(r.Data) > 0 && json.Unmarshal(r.Data, &d) == nil && !d.Running && d.ID != "" {
				closeByInst(d.ID, r.At)
			}
		}
	}
	return started, order, byID
}

func isASCIIWhitespaceByte(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

// inspectJSONLStream checks that path exists, is readable beneath roots without
// following symlinks or blocking on FIFOs, contains at least one JSON line, and
// contains no torn/truncated invalid-JSON lines.
func inspectJSONLStream(path string, roots ...string) (ok bool, reason string) {
	if path == "" {
		return false, "headless stdout path missing"
	}
	data, err := safefs.ReadFileNoFollow(safefs.AnchorRoot(path, roots...), path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !errors.Is(err, safefs.ErrUnsafePath) {
			return false, "headless stdout stream missing"
		}
		return false, fmt.Sprintf("headless stdout stream unreadable: %v", err)
	}
	if len(data) == 0 {
		return false, "headless stdout stream is empty"
	}
	validLines := 0
	lineStart := 0
	for i := 0; i <= len(data); i++ {
		if i < len(data) && data[i] != '\n' {
			continue
		}
		seg := data[lineStart:i]
		lineStart = i + 1
		s, e := 0, len(seg)
		for s < e && isASCIIWhitespaceByte(seg[s]) {
			s++
		}
		for e > s && isASCIIWhitespaceByte(seg[e-1]) {
			e--
		}
		if s == e {
			continue
		}
		if !json.Valid(seg[s:e]) {
			return false, "headless stdout stream is truncated or contains malformed JSONL"
		}
		validLines++
	}
	if validLines == 0 {
		return false, "headless stdout stream is empty"
	}
	return true, ""
}

// normalizeObservedMCPCalls reverse-maps any normalized server names (such as
// dotted or '__'-containing Claude server names when system/init was absent)
// back to the launch's raw gateway server names without branching on harness name.
func normalizeObservedMCPCalls(calls []harness.ObservedMCPCall, rawServers []string) []harness.ObservedMCPCall {
	if len(calls) == 0 || len(rawServers) == 0 {
		return calls
	}
	known := make([]string, 0, len(rawServers)*2)
	toRaw := make(map[string]string, len(rawServers)*2)
	for _, raw := range rawServers {
		if raw == "" {
			continue
		}
		if _, seen := toRaw[raw]; !seen {
			known = append(known, raw)
			toRaw[raw] = raw
		}
	}
	for _, raw := range rawServers {
		if raw == "" {
			continue
		}
		norm := form.NormalizeClaudeMCPServerSegment(raw)
		if norm == "" || norm == raw || form.CheckMCPServerName(norm) != nil {
			continue
		}
		if _, seen := toRaw[norm]; !seen {
			known = append(known, norm)
			toRaw[norm] = raw
		}
	}

	out := slices.Clone(calls)
	for i := range out {
		c := &out[i]
		if _, exact := toRaw[c.Server]; exact && slices.Contains(rawServers, c.Server) {
			continue
		}
		if mapped, ok := toRaw[c.Server]; ok {
			c.Server = mapped
			continue
		}
		full := form.FormatMCPToolName(c.Server, c.Tool)
		if srv, toolName, ok := form.ParseMCPToolServer(full, known); ok && toolName != "*" {
			if mapped, has := toRaw[srv]; has {
				c.Server = mapped
			} else {
				c.Server = srv
			}
			c.Tool = toolName
		}
	}
	return out
}

type mcpCallMatchKey struct {
	server     string
	tool       string
	argsDigest string
}

func makeMCPCallMatchKey(server, tool, argsDigest, emptyArgsDigest string) mcpCallMatchKey {
	if argsDigest == "" {
		argsDigest = emptyArgsDigest
	}
	return mcpCallMatchKey{
		server:     server,
		tool:       tool,
		argsDigest: argsDigest,
	}
}

func isPostCommitReceipt(r mcpgw.CallReceipt, commitAt time.Time) bool {
	return !commitAt.IsZero() && !r.CompletedAt.IsZero() && r.CompletedAt.After(commitAt)
}

func isTimeoutOrCancelledReceipt(r mcpgw.CallReceipt) bool {
	return r.Status == mcpgw.CallStatusTimedOut || r.Status == mcpgw.CallStatusCancelled
}

func classifyUnmatchedReceipt(r mcpgw.CallReceipt, harnessName string, commitAt time.Time) CorrelatedMCPCall {
	state := DeliveryMissingBeforeCommit
	if isPostCommitReceipt(r, commitAt) || isTimeoutOrCancelledReceipt(r) {
		state = DeliveryTimedOut
	}
	return CorrelatedMCPCall{
		Receipt:       r,
		Harness:       harnessName,
		DeliveryState: state,
	}
}

func classifyPairedReceipt(r mcpgw.CallReceipt, s harness.ObservedMCPCall, harnessName string, commitAt time.Time) CorrelatedMCPCall {
	out := CorrelatedMCPCall{
		Receipt: r,
		Harness: harnessName,
	}
	attachStream := func() {
		out.StreamCallID = s.StreamCallID
		out.StreamStatus = s.Status
		out.StreamSeqIndex = s.SeqIndex
	}
	if isPostCommitReceipt(r, commitAt) {
		out.DeliveryState = DeliveryTimedOut
		if s.Status == "error" || s.Status == "in_progress" {
			attachStream()
		}
		return out
	}
	if isTimeoutOrCancelledReceipt(r) {
		switch s.Status {
		case "error":
			out.DeliveryState = DeliveryErrored
			attachStream()
		case "in_progress":
			out.DeliveryState = DeliveryTimedOut
			attachStream()
		default:
			out.DeliveryState = DeliveryTimedOut
		}
		return out
	}
	switch s.Status {
	case "completed":
		out.DeliveryState = DeliveryReceived
		attachStream()
	case "error":
		out.DeliveryState = DeliveryErrored
		attachStream()
	case "in_progress":
		out.DeliveryState = DeliveryMissingBeforeCommit
		attachStream()
	default:
		out.DeliveryState = DeliveryUnobservable
		out.UnobservableReason = fmt.Sprintf("unrecognized stream call status %q", s.Status)
	}
	return out
}

func compatibleReceiptAndStream(r mcpgw.CallReceipt, s harness.ObservedMCPCall, commitAt time.Time) bool {
	if isPostCommitReceipt(r, commitAt) || isTimeoutOrCancelledReceipt(r) || r.IsError {
		return s.Status == "error" || s.Status == "in_progress"
	}
	return s.Status == "completed" || s.Status == "error" || s.Status == "in_progress"
}

func capWays2(n int) int {
	if n >= 2 {
		return 2
	}
	return n
}

// correlateIdenticalCallGroup correlates m receipts with k stream observations
// sharing the exact same (Server, Tool, ArgsDigest) within a single LaunchID.
func correlateIdenticalCallGroup(receipts []mcpgw.CallReceipt, streams []harness.ObservedMCPCall, harnessName string, commitAt time.Time) (out []CorrelatedMCPCall, ambiguous bool) {
	m, k := len(receipts), len(streams)
	out = make([]CorrelatedMCPCall, m)
	if m == 0 {
		return out, false
	}
	if k == 0 {
		for i, r := range receipts {
			out[i] = classifyUnmatchedReceipt(r, harnessName, commitAt)
		}
		return out, false
	}
	if m == k {
		for i, r := range receipts {
			out[i] = classifyPairedReceipt(r, streams[i], harnessName, commitAt)
			if out[i].DeliveryState == DeliveryUnobservable {
				ambiguous = true
			}
		}
		return out, ambiguous
	}

	markAmbiguous := func(i int) {
		ambiguous = true
		out[i] = CorrelatedMCPCall{
			Receipt:            receipts[i],
			Harness:            harnessName,
			DeliveryState:      DeliveryUnobservable,
			UnobservableReason: "ambiguous duplicate call correlation",
			AmbiguousDuplicate: true,
		}
	}

	if m > k {
		fwd := make([][]int, m+1)
		bwd := make([][]int, m+1)
		for i := range m + 1 {
			fwd[i] = make([]int, k+1)
			bwd[i] = make([]int, k+1)
			fwd[i][0] = 1
			bwd[i][k] = 1
		}
		for i := 1; i <= m; i++ {
			for j := 1; j <= k; j++ {
				ways := fwd[i-1][j]
				if compatibleReceiptAndStream(receipts[i-1], streams[j-1], commitAt) {
					ways = capWays2(ways + fwd[i-1][j-1])
				}
				fwd[i][j] = ways
			}
		}
		for i := m - 1; i >= 0; i-- {
			for j := k - 1; j >= 0; j-- {
				ways := bwd[i+1][j]
				if compatibleReceiptAndStream(receipts[i], streams[j], commitAt) {
					ways = capWays2(ways + bwd[i+1][j+1])
				}
				bwd[i][j] = ways
			}
		}
		if fwd[m][k] == 0 {
			for i := range m {
				markAmbiguous(i)
			}
			return out, true
		}
		for i := range m {
			canUnmatch := false
			for j := 0; j <= k; j++ {
				if fwd[i][j] > 0 && bwd[i+1][j] > 0 {
					canUnmatch = true
					break
				}
			}
			matchedJ := -1
			multiMatch := false
			for j := range k {
				if compatibleReceiptAndStream(receipts[i], streams[j], commitAt) && fwd[i][j] > 0 && bwd[i+1][j+1] > 0 {
					if matchedJ >= 0 {
						multiMatch = true
						break
					}
					matchedJ = j
				}
			}
			switch {
			case !canUnmatch && !multiMatch && matchedJ >= 0:
				out[i] = classifyPairedReceipt(receipts[i], streams[matchedJ], harnessName, commitAt)
				if out[i].DeliveryState == DeliveryUnobservable {
					ambiguous = true
				}
			case canUnmatch && !multiMatch && matchedJ < 0:
				out[i] = classifyUnmatchedReceipt(receipts[i], harnessName, commitAt)
			default:
				markAmbiguous(i)
			}
		}
		return out, ambiguous
	}

	// k > m: more stream observations than gateway receipts. A stream observation
	// can only lack a gateway receipt when it did not complete ("in_progress" or
	// client-side pre-gateway "error").
	canSkipStream := func(s harness.ObservedMCPCall) bool {
		return s.Status != "completed"
	}
	fwd := make([][]int, m+1)
	bwd := make([][]int, m+1)
	for i := range m + 1 {
		fwd[i] = make([]int, k+1)
		bwd[i] = make([]int, k+1)
	}
	fwd[0][0] = 1
	for j := 1; j <= k; j++ {
		if canSkipStream(streams[j-1]) {
			fwd[0][j] = fwd[0][j-1]
		}
	}
	for i := 1; i <= m; i++ {
		for j := 1; j <= k; j++ {
			ways := 0
			if canSkipStream(streams[j-1]) {
				ways = fwd[i][j-1]
			}
			if compatibleReceiptAndStream(receipts[i-1], streams[j-1], commitAt) {
				ways = capWays2(ways + fwd[i-1][j-1])
			}
			fwd[i][j] = ways
		}
	}
	bwd[m][k] = 1
	for j := k - 1; j >= 0; j-- {
		if canSkipStream(streams[j]) {
			bwd[m][j] = bwd[m][j+1]
		}
	}
	for i := m - 1; i >= 0; i-- {
		for j := k - 1; j >= 0; j-- {
			ways := 0
			if canSkipStream(streams[j]) {
				ways = bwd[i][j+1]
			}
			if compatibleReceiptAndStream(receipts[i], streams[j], commitAt) {
				ways = capWays2(ways + bwd[i+1][j+1])
			}
			bwd[i][j] = ways
		}
	}
	if fwd[m][k] == 0 {
		for i := range m {
			markAmbiguous(i)
		}
		return out, true
	}
	for i := range m {
		matchedJ := -1
		multiMatch := false
		for j := range k {
			if compatibleReceiptAndStream(receipts[i], streams[j], commitAt) && fwd[i][j] > 0 && bwd[i+1][j+1] > 0 {
				if matchedJ >= 0 {
					multiMatch = true
					break
				}
				matchedJ = j
			}
		}
		if !multiMatch && matchedJ >= 0 {
			out[i] = classifyPairedReceipt(receipts[i], streams[matchedJ], harnessName, commitAt)
			if out[i].DeliveryState == DeliveryUnobservable {
				ambiguous = true
			}
		} else {
			markAmbiguous(i)
		}
	}
	return out, ambiguous
}

// correlateLaunchCalls correlates all CallReceipts of a readable launch against
// its parsed stream observations and applies within-launch timeout recovery linkage.
func correlateLaunchCalls(calls []mcpgw.CallReceipt, streamCalls []harness.ObservedMCPCall, harnessName string, commitAt time.Time) (out []CorrelatedMCPCall, ambiguousKeys []mcpCallMatchKey) {
	if len(calls) == 0 {
		return nil, nil
	}
	out = make([]CorrelatedMCPCall, len(calls))

	emptyArgsDigest, _ := form.CanonicalMCPArgsDigest(nil)
	type serverToolPair struct {
		server string
		tool   string
	}
	redactedPairs := map[serverToolPair]bool{}
	for _, c := range calls {
		if c.ArgsDigest == "" {
			redactedPairs[serverToolPair{server: c.Server, tool: c.Tool}] = true
		}
	}
	matchKeyFor := func(server, tool, argsDigest string) mcpCallMatchKey {
		if redactedPairs[serverToolPair{server: server, tool: tool}] {
			return mcpCallMatchKey{server: server, tool: tool}
		}
		return makeMCPCallMatchKey(server, tool, argsDigest, emptyArgsDigest)
	}

	receiptIdxsByKey := map[mcpCallMatchKey][]int{}
	var keyOrder []mcpCallMatchKey
	for idx, c := range calls {
		k := matchKeyFor(c.Server, c.Tool, c.ArgsDigest)
		if _, seen := receiptIdxsByKey[k]; !seen {
			keyOrder = append(keyOrder, k)
		}
		receiptIdxsByKey[k] = append(receiptIdxsByKey[k], idx)
	}

	streamsByKey := map[mcpCallMatchKey][]harness.ObservedMCPCall{}
	for _, sc := range streamCalls {
		k := matchKeyFor(sc.Server, sc.Tool, sc.ArgsDigest)
		if _, relevant := receiptIdxsByKey[k]; relevant {
			streamsByKey[k] = append(streamsByKey[k], sc)
		}
	}

	for _, k := range keyOrder {
		rIdxs := receiptIdxsByKey[k]
		groupReceipts := make([]mcpgw.CallReceipt, len(rIdxs))
		for i, rIdx := range rIdxs {
			groupReceipts[i] = calls[rIdx]
		}
		correlatedGroup, amb := correlateIdenticalCallGroup(groupReceipts, streamsByKey[k], harnessName, commitAt)
		if amb {
			ambiguousKeys = append(ambiguousKeys, k)
		}
		for i, rIdx := range rIdxs {
			out[rIdx] = correlatedGroup[i]
		}
	}

	// Recovery linkage: within the same LaunchID, link any DeliveryTimedOut call
	// to the first chronologically later call with identical (Server, Tool, ArgsDigest)
	// classified as DeliveryReceived.
	for i := range out {
		if out[i].DeliveryState != DeliveryTimedOut {
			continue
		}
		wantKey := matchKeyFor(out[i].Receipt.Server, out[i].Receipt.Tool, out[i].Receipt.ArgsDigest)
		for j := i + 1; j < len(out); j++ {
			if out[j].DeliveryState != DeliveryReceived {
				continue
			}
			gotKey := matchKeyFor(out[j].Receipt.Server, out[j].Receipt.Tool, out[j].Receipt.ArgsDigest)
			if gotKey == wantKey {
				out[i].RecoveredByCallID = out[j].Receipt.CallID
				break
			}
		}
	}
	return out, ambiguousKeys
}

func isPostSettlementCleanupReason(reason string) bool {
	return reason == "unreferenced launch cleanup" || reason == "seed completed"
}

func launchCrossedGatewayLoss(launch *telemetryLaunch, events []mcpgw.LaunchEventReceipt, proofDoc *mcpgw.LaunchInventoryProofDoc) bool {
	if launch != nil && launch.gatewayLost {
		return true
	}
	var expectedInst string
	var commitAt time.Time
	if launch != nil {
		expectedInst = launch.gatewayInstanceID
		commitAt = launch.commitAt
	}
	for _, ev := range events {
		if expectedInst != "" && ev.InstanceID != "" && ev.InstanceID != expectedInst {
			return true
		}
		if ev.Event == "revoked" && !isPostSettlementCleanupReason(ev.Reason) {
			if commitAt.IsZero() || (!ev.At.IsZero() && ev.At.Before(commitAt)) {
				return true
			}
		}
	}
	if proofDoc != nil {
		if expectedInst != "" && proofDoc.InstanceID != "" && proofDoc.InstanceID != expectedInst {
			return true
		}
		if proofDoc.Revoked && !isPostSettlementCleanupReason(proofDoc.RevokeReason) {
			if commitAt.IsZero() || (!proofDoc.RevokedAt.IsZero() && proofDoc.RevokedAt.Before(commitAt)) {
				return true
			}
		}
	}
	return false
}

// MCPTelemetry derives a pure two-state MCP delivery telemetry report for run
// from run's immutable journal records and gateway receipts without writing to
// disk or mutating journal state.
func (e *Engine) MCPTelemetry(run RunID) (MCPTelemetryReport, error) {
	if e == nil {
		return MCPTelemetryReport{}, fmt.Errorf("%w: nil engine", ErrRejected)
	}
	recs, err := e.readRecords(run)
	if err != nil {
		return MCPTelemetryReport{}, err
	}
	if len(recs) == 0 || recs[0].Kind != JournalRunStarted {
		return MCPTelemetryReport{}, fmt.Errorf("%w: first record is not run_started", ErrCorruptJournal)
	}

	started, launchOrder, launchesByID := collectTelemetryLaunches(recs)
	for _, lid := range launchOrder {
		if l := launchesByID[lid]; l != nil && l.gatewayLost {
			// Preserve run-level GatewayLost even when receipts log is absent or had 0 calls.
			break
		}
	}
	hasGatewayLaunches := len(launchOrder) > 0

	rep := MCPTelemetryReport{
		Run:               run,
		TelemetryComplete: true,
	}
	runDir := e.resolveRunDir(run)
	trusted := e.trustedRoots(run)
	if runDir != "" {
		trusted = append(trusted, runDir)
	}
	var invDir, invAnchor string
	if runDir != "" {
		invDir = filepath.Join(runDir, "mcpgw", "inventory")
		invAnchor = safefs.AnchorRoot(invDir, trusted...)
	}
	for _, lid := range launchOrder {
		var proofPtr *mcpgw.LaunchInventoryProofDoc
		if invDir != "" {
			doc, found, perr := mcpgw.ReadLaunchInventoryProof(invAnchor, invDir, lid)
			if perr != nil {
				appendIncompleteReason(&rep, fmt.Sprintf("corrupt inventory proof for launch %s: %v", lid, perr))
			} else if found {
				proofPtr = &doc
			}
		}
		if launchCrossedGatewayLoss(launchesByID[lid], nil, proofPtr) {
			rep.GatewayLost = true
			break
		}
	}

	receiptAnchor, receiptPath := e.mcpGatewayReceiptsPathFor(run, runDir)
	if receiptPath == "" {
		if hasGatewayLaunches {
			appendIncompleteReason(&rep, "run directory unavailable for gateway receipts")
		}
		return rep, nil
	}

	receiptRecs, existed, truncated, readErr := mcpgw.ReadReceiptLogAnchored(receiptAnchor, receiptPath)
	if readErr != nil {
		appendIncompleteReason(&rep, fmt.Sprintf("corrupt gateway receipts log: %v", readErr))
		return rep, nil
	}
	if !existed {
		if hasGatewayLaunches {
			appendIncompleteReason(&rep, "gateway receipts log missing")
		}
		return rep, nil
	}
	if truncated {
		appendIncompleteReason(&rep, "gateway receipts log has uncommitted trailing bytes (truncated)")
	}

	type invKey struct {
		launchID string
		server   string
	}
	invLatest := map[invKey]mcpgw.InventoryReceipt{}
	callsByLaunch := map[string][]mcpgw.CallReceipt{}
	deliveryByCallID := map[string]mcpgw.DeliveryReceipt{}
	eventsByLaunch := map[string][]mcpgw.LaunchEventReceipt{}
	var extraLaunchOrder []string
	seenLaunch := make(map[string]bool, len(launchOrder))
	for _, lid := range launchOrder {
		seenLaunch[lid] = true
	}

	for _, rec := range receiptRecs {
		switch rec.Kind {
		case mcpgw.ReceiptKindInventory:
			if rec.Inventory == nil {
				continue
			}
			inv := *rec.Inventory
			if !seenLaunch[inv.LaunchID] {
				seenLaunch[inv.LaunchID] = true
				extraLaunchOrder = append(extraLaunchOrder, inv.LaunchID)
			}
			invLatest[invKey{launchID: inv.LaunchID, server: inv.Server}] = inv
		case mcpgw.ReceiptKindCall:
			if rec.Call == nil {
				continue
			}
			c := *rec.Call
			if !seenLaunch[c.LaunchID] {
				seenLaunch[c.LaunchID] = true
				extraLaunchOrder = append(extraLaunchOrder, c.LaunchID)
			}
			callsByLaunch[c.LaunchID] = append(callsByLaunch[c.LaunchID], c)
		case mcpgw.ReceiptKindDelivery:
			if rec.Delivery == nil || rec.Delivery.CallID == "" {
				continue
			}
			d := *rec.Delivery
			if d.LaunchID != "" && !seenLaunch[d.LaunchID] {
				seenLaunch[d.LaunchID] = true
				extraLaunchOrder = append(extraLaunchOrder, d.LaunchID)
			}
			deliveryByCallID[d.CallID] = d
		case mcpgw.ReceiptKindLaunchEvent:
			if rec.LaunchEvent == nil {
				continue
			}
			ev := *rec.LaunchEvent
			if !seenLaunch[ev.LaunchID] {
				seenLaunch[ev.LaunchID] = true
				extraLaunchOrder = append(extraLaunchOrder, ev.LaunchID)
			}
			eventsByLaunch[ev.LaunchID] = append(eventsByLaunch[ev.LaunchID], ev)
		}
	}

	allLaunches := make([]string, 0, len(launchOrder)+len(extraLaunchOrder))
	allLaunches = append(allLaunches, launchOrder...)
	allLaunches = append(allLaunches, extraLaunchOrder...)

	// Collect latest InventoryReceipt per (LaunchID, Server) in deterministic order.
	invServersByLaunch := map[string][]string{}
	for k := range invLatest {
		invServersByLaunch[k.launchID] = append(invServersByLaunch[k.launchID], k.server)
	}
	for _, lid := range allLaunches {
		servers := invServersByLaunch[lid]
		if len(servers) == 0 {
			continue
		}
		slices.Sort(servers)
		for _, srv := range servers {
			rep.Inventories = append(rep.Inventories, invLatest[invKey{launchID: lid, server: srv}])
		}
	}

	var headlessCfg *HeadlessConfig
	if started != nil {
		headlessCfg = started.Headless
	}

	for _, lid := range allLaunches {
		var proofPtr *mcpgw.LaunchInventoryProofDoc
		if invDir != "" {
			doc, found, perr := mcpgw.ReadLaunchInventoryProof(invAnchor, invDir, lid)
			if perr != nil {
				appendIncompleteReason(&rep, fmt.Sprintf("corrupt inventory proof for launch %s: %v", lid, perr))
			} else if found {
				proofPtr = &doc
			}
		}
		launchLost := launchCrossedGatewayLoss(launchesByID[lid], eventsByLaunch[lid], proofPtr)
		if launchLost {
			rep.GatewayLost = true
		}
		calls := callsByLaunch[lid]
		if len(calls) == 0 {
			continue
		}
		slices.SortStableFunc(calls, func(a, b mcpgw.CallReceipt) int {
			return a.StartedAt.Compare(b.StartedAt)
		})

		attachDelivery := func(cc CorrelatedMCPCall) CorrelatedMCPCall {
			if d, ok := deliveryByCallID[cc.Receipt.CallID]; ok {
				dCopy := d
				cc.Delivery = &dCopy
			}
			return cc
		}

		launch, known := launchesByID[lid]
		if !known {
			appendIncompleteReason(&rep, fmt.Sprintf("launch %s missing from journal", lid))
			for _, c := range calls {
				rep.Calls = append(rep.Calls, attachDelivery(CorrelatedMCPCall{
					Receipt:            c,
					DeliveryState:      DeliveryUnobservable,
					UnobservableReason: "launch record missing from journal",
					GatewayLost:        launchLost,
				}))
			}
			continue
		}

		normHarness := normalizeHarness(launch.harness)
		hl := harness.HeadlessFor(normHarness)
		if hl == nil || headlessCfg.customCmd(launch.harness) != nil {
			reason := "unsupported or custom headless stream"
			appendIncompleteReason(&rep, fmt.Sprintf("launch %s: %s", lid, reason))
			for _, c := range calls {
				rep.Calls = append(rep.Calls, attachDelivery(CorrelatedMCPCall{
					Receipt:            c,
					Harness:            normHarness,
					DeliveryState:      DeliveryUnobservable,
					UnobservableReason: reason,
					GatewayLost:        launchLost,
				}))
			}
			continue
		}

		if ok, why := inspectJSONLStream(launch.out, trusted...); !ok {
			appendIncompleteReason(&rep, fmt.Sprintf("launch %s: %s", lid, why))
			for _, c := range calls {
				rep.Calls = append(rep.Calls, attachDelivery(CorrelatedMCPCall{
					Receipt:            c,
					Harness:            normHarness,
					DeliveryState:      DeliveryUnobservable,
					UnobservableReason: why,
					GatewayLost:        launchLost,
				}))
			}
			continue
		}

		if h := readHeadlessStreamHook; h != nil {
			h(launch.harness, launch.out)
		}
		allowDisk := !e.recordedReplay && (e.opts.HeadlessProcess == nil || launch.home != "")
		reading := hl.ReadStream(harness.StreamReadContext{
			Env:             headlessHomeEnv(launch.harness, launch.home),
			SessionID:       launch.session,
			Ephemeral:       launch.ephemeral,
			AllowDiskEnrich: allowDisk,
		}, launch.out)

		rawServers := mergeStringSet(nil, launch.servers)
		rawServers = mergeStringSet(rawServers, invServersByLaunch[lid])
		for _, c := range calls {
			if c.Server != "" && !slices.Contains(rawServers, c.Server) {
				rawServers = append(rawServers, c.Server)
			}
		}
		streamCalls := normalizeObservedMCPCalls(reading.MCPCalls, rawServers)

		correlated, _ := correlateLaunchCalls(calls, streamCalls, normHarness, launch.commitAt)
		for i := range correlated {
			correlated[i] = attachDelivery(correlated[i])
			if launchLost {
				correlated[i].GatewayLost = true
			}
			cc := correlated[i]
			if cc.DeliveryState == DeliveryUnobservable && !cc.AmbiguousDuplicate {
				appendIncompleteReason(&rep, fmt.Sprintf("launch %s: %s", lid, cmp.Or(cc.UnobservableReason, "unobservable MCP call delivery")))
			}
		}
		rep.Calls = append(rep.Calls, correlated...)
	}

	rep.Summary = buildMCPTelemetrySummary(rep.Calls)
	return rep, nil
}

func buildMCPTelemetrySummary(calls []CorrelatedMCPCall) MCPTelemetrySummary {
	if len(calls) == 0 {
		return MCPTelemetrySummary{}
	}
	sum := MCPTelemetrySummary{
		TotalCalls:      len(calls),
		ByStatus:        map[string]int{},
		ByDeliveryState: map[string]int{},
	}
	for _, c := range calls {
		if c.Receipt.Status != "" {
			sum.ByStatus[string(c.Receipt.Status)]++
		}
		if c.DeliveryState != "" {
			sum.ByDeliveryState[string(c.DeliveryState)]++
		}
		if c.Harness != "" {
			if sum.ByHarness == nil {
				sum.ByHarness = map[string]int{}
			}
			sum.ByHarness[c.Harness]++
		}
		if c.RecoveredByCallID != "" {
			sum.RecoveredCount++
		}
		if c.AmbiguousDuplicate {
			sum.AmbiguousDuplicateCount++
		}
	}
	if len(sum.ByStatus) == 0 {
		sum.ByStatus = nil
	}
	if len(sum.ByDeliveryState) == 0 {
		sum.ByDeliveryState = nil
	}
	return sum
}

// RenderMCPTelemetry formats an MCPTelemetryReport as a deterministic human-readable
// plain-text summary and table.
func RenderMCPTelemetry(rep MCPTelemetryReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Run: %s\n", rep.Run)
	fmt.Fprintf(&b, "Telemetry complete: %t\n", rep.TelemetryComplete)
	if rep.GatewayLost {
		fmt.Fprintln(&b, "Gateway lost: true")
	}
	for _, reason := range rep.IncompleteReasons {
		fmt.Fprintf(&b, "Incomplete: %s\n", reason)
	}
	fmt.Fprintf(&b, "Total calls: %d\n", rep.Summary.TotalCalls)
	if rep.Summary.RecoveredCount > 0 {
		fmt.Fprintf(&b, "Recovered calls: %d\n", rep.Summary.RecoveredCount)
	}
	if rep.Summary.AmbiguousDuplicateCount > 0 {
		fmt.Fprintf(&b, "Ambiguous duplicate calls: %d\n", rep.Summary.AmbiguousDuplicateCount)
	}
	writeSortedCountMap(&b, "By status", rep.Summary.ByStatus)
	writeSortedCountMap(&b, "By delivery", rep.Summary.ByDeliveryState)
	writeSortedCountMap(&b, "By harness", rep.Summary.ByHarness)

	if len(rep.Inventories) > 0 {
		b.WriteByte('\n')
		invHeaders := []string{"LAUNCH", "SERVER", "STATUS", "TOOLS", "PAGES"}
		invRows := make([][]string, len(rep.Inventories))
		for i, inv := range rep.Inventories {
			invRows[i] = []string{
				inv.LaunchID,
				inv.Server,
				string(inv.Status),
				strconv.Itoa(inv.ToolCount),
				strconv.Itoa(inv.PagesServed),
			}
		}
		writeAlignedTable(&b, invHeaders, invRows)
	}

	if len(rep.Calls) > 0 {
		b.WriteByte('\n')
		callHeaders := []string{"CALL", "LAUNCH", "HARNESS", "SERVER", "TOOL", "STATUS", "DELIVERY", "WAIT_MS", "RECOVERED_BY"}
		callRows := make([][]string, len(rep.Calls))
		for i, c := range rep.Calls {
			dur := c.Receipt.DurationMS
			if dur == 0 && !c.Receipt.StartedAt.IsZero() && c.Receipt.CompletedAt.After(c.Receipt.StartedAt) {
				dur = c.Receipt.CompletedAt.Sub(c.Receipt.StartedAt).Milliseconds()
			}
			callRows[i] = []string{
				c.Receipt.CallID,
				c.Receipt.LaunchID,
				cmp.Or(c.Harness, "-"),
				c.Receipt.Server,
				c.Receipt.Tool,
				string(c.Receipt.Status),
				string(c.DeliveryState),
				strconv.FormatInt(dur, 10),
				cmp.Or(c.RecoveredByCallID, "-"),
			}
		}
		writeAlignedTable(&b, callHeaders, callRows)
	}
	return b.String()
}

func writeSortedCountMap(b *strings.Builder, label string, m map[string]int) {
	if len(m) == 0 {
		return
	}
	b.WriteString(label)
	b.WriteString(": ")
	for i, k := range slices.Sorted(maps.Keys(m)) {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.Itoa(m[k]))
	}
	b.WriteByte('\n')
}

func writeAlignedTable(b *strings.Builder, headers []string, rows [][]string) {
	widths := make([]int, len(headers))
	for i, h := range headers {
		widths[i] = len(h)
	}
	for _, r := range rows {
		for i, cell := range r {
			if len(cell) > widths[i] {
				widths[i] = len(cell)
			}
		}
	}
	writeLine := func(cells []string) {
		for i, cell := range cells {
			if i > 0 {
				b.WriteString("  ")
			}
			b.WriteString(cell)
			if i+1 < len(cells) {
				for range widths[i] - len(cell) {
					b.WriteByte(' ')
				}
			}
		}
		b.WriteByte('\n')
	}
	writeLine(headers)
	for _, r := range rows {
		writeLine(r)
	}
}
