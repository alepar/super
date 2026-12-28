package wf

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

// ErrIsolatedPaused is returned by RunIsolated when the isolated run pauses at
// a human gate, recovery offer, or breakpoint and OnPause is nil.
var ErrIsolatedPaused = errors.New("isolated workflow run paused")

// IsolatedRunConfig configures a programmatic isolated sub-run executed via
// RunIsolated.
type IsolatedRunConfig struct {
	Def                           *Def
	Registration                  *Registration
	Workspace                     string
	StateRoot                     string
	ParentStateRoot               string
	Params                        map[string]string
	Options                       any
	Budget                        *RunBudget
	ResumeRunID                   RunID
	ResumeStopped                 bool
	Adapters                      *Adapters
	Headless                      *HeadlessConfig
	HeadlessProcess               HeadlessProcess
	Environ                       []string
	Binary                        string
	NamedBinary                   bool
	VerbLine                      func(run RunID, verb string, args ...string) string
	Poll                          time.Duration
	ParentLink                    *mcpgw.RunLink
	Tags                          map[string]string
	ResolverFactory               mcpgw.ResolverFactory
	RequireGateway                bool
	GatewayBinding                json.RawMessage
	GatewayOmitBindingFromJournal bool
	GatewayDrainTimeout           time.Duration
	GatewayToolTimeout            time.Duration
	GatewayStartupTimeout         time.Duration
	GatewayServerTimeoutMargin    time.Duration
	GatewayReceiptsDir            string
	GatewayInventoryProofMode     os.FileMode
	GatewayReceiptRedaction       mcpgw.ReceiptRedaction
	GatewayTokenEnvVar            string
	GatewayLaunchConfigDir        string
	GatewayLaunchConfigPrefix     string
	OnPause                       func(ctx context.Context, pauses []DrivePause) error
	Out                           io.Writer
}

// IsolatedRunResult holds the terminal outcome, decoded terminal value, and
// usage report of a completed isolated sub-run.
type IsolatedRunResult[Out any] struct {
	RunID    RunID
	Outcome  Outcome
	Terminal string
	Value    Out
	HasValue bool
	Usage    UsageReport
	StateDir string
}

func relEscapesParent(rel string) bool {
	if rel == ".." {
		return true
	}
	return len(rel) > 2 && rel[0] == '.' && rel[1] == '.' && rel[2] == filepath.Separator
}

func pathsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	cleanA := filepath.Clean(a)
	cleanB := filepath.Clean(b)
	if relAB, err := filepath.Rel(cleanA, cleanB); err == nil && !relEscapesParent(relAB) {
		return true
	}
	if relBA, err := filepath.Rel(cleanB, cleanA); err == nil && !relEscapesParent(relBA) {
		return true
	}
	return false
}

func canonicalPathForContainment(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	cur := filepath.Clean(abs)
	var tail []string
	for {
		resolved, rerr := filepath.EvalSymlinks(cur)
		if rerr == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(abs), nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func scrubbedIsolatedEnviron(base []string, extraDrop ...string) []string {
	drop := append(harness.HeadlessScrub(), MCPGatewayControlVar, MCPGatewayLaunchTokenVar, MCPGatewayReceiptsDirVar, "SUPER_WF_STATE_DIR")
	for _, k := range extraDrop {
		if k != "" {
			drop = append(drop, k)
		}
	}
	return harness.ScrubbedEnv(base, drop)
}

// RunIsolated runs cfg.Def to completion in an isolated file-backed journal
// rooted at cfg.StateRoot, scrubbing parent workflow/harness identity and
// gateway control environment variables and preventing recursive gateway
// inheritance unless cfg.ResolverFactory (or cfg.RequireGateway) is explicitly
// provided.
func RunIsolated[Out any](ctx context.Context, cfg IsolatedRunConfig) (IsolatedRunResult[Out], error) {
	var res IsolatedRunResult[Out]
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}

	def := cfg.Def
	if def == nil && cfg.Registration != nil {
		def = cfg.Registration.Def
	}
	if def == nil {
		return res, fmt.Errorf("%w: RunIsolated requires a non-nil Def", ErrRejected)
	}
	if cfg.Registration != nil && cfg.Registration.Def != nil && cfg.Registration.Def != def {
		return res, fmt.Errorf("%w: RunIsolated Def does not match Registration.Def", ErrRejected)
	}
	if cfg.StateRoot == "" {
		return res, fmt.Errorf("%w: RunIsolated requires a non-empty StateRoot", ErrRejected)
	}

	absStateRoot, err := filepath.Abs(cfg.StateRoot)
	if err != nil {
		return res, err
	}
	canonState, err := canonicalPathForContainment(absStateRoot)
	if err != nil {
		return res, err
	}

	baseEnv := cfg.Environ
	if baseEnv == nil {
		baseEnv = os.Environ()
	}

	if cfg.ParentStateRoot != "" {
		canonParent, perr := canonicalPathForContainment(cfg.ParentStateRoot)
		if perr != nil {
			return res, perr
		}
		if pathsOverlap(canonState, canonParent) {
			return res, fmt.Errorf("%w: RunIsolated StateRoot %s overlaps ParentStateRoot %s", ErrRejected, absStateRoot, cfg.ParentStateRoot)
		}
	}
	if ambientState := envValue(baseEnv, "SUPER_WF_STATE_DIR"); ambientState != "" {
		canonAmbient, aerr := canonicalPathForContainment(ambientState)
		if aerr != nil {
			return res, aerr
		}
		if pathsOverlap(canonState, canonAmbient) {
			return res, fmt.Errorf("%w: RunIsolated StateRoot %s overlaps ambient SUPER_WF_STATE_DIR %s", ErrRejected, absStateRoot, ambientState)
		}
	}

	if cfg.RequireGateway && cfg.ResolverFactory == nil {
		return res, fmt.Errorf("%w: RunIsolated RequireGateway requires a non-nil ResolverFactory", ErrGatewayBindingChanged)
	}

	ws := cfg.Workspace
	if ws == "" {
		ws = "."
	}
	absWS, err := realPath(ws)
	if err != nil {
		return res, err
	}

	cleanEnv := scrubbedIsolatedEnviron(baseEnv, cfg.GatewayTokenEnvVar)

	params := maps.Clone(cfg.Params)
	if params == nil {
		params = map[string]string{}
	}
	if cfg.Registration != nil {
		deriveAssets := effectiveAssets(def, "")
		if repoAssets := resolveWorkspaceAssets(def, absWS); repoAssets != "" {
			deriveAssets = repoAssets
		}
		rc := RunContext{
			Assets:    deriveAssets,
			Params:    params,
			Workspace: absWS,
			Now:       time.Now().UTC(),
		}
		if err := cfg.Registration.resolveParams(params, rc); err != nil {
			return res, fmt.Errorf("RunIsolated: definition %s %w", def.name, err)
		}
		if err := cfg.Registration.deriveAtCreation(params, rc); err != nil {
			return res, fmt.Errorf("RunIsolated: definition %s %w", def.name, err)
		}
	}

	options := cfg.Options
	if options == nil && cfg.Registration != nil {
		options = cfg.Registration.DefaultOptions
	}
	var budget RunBudget
	if cfg.Budget != nil {
		budget = *cfg.Budget
	} else if cfg.Registration != nil && cfg.Registration.Budget != nil {
		budget = DefaultBudget(def, cfg.Registration.Budget, options)
	}
	pagedPrompts := cfg.Registration != nil && cfg.Registration.PagedPrompts

	toolTimeout := cfg.GatewayToolTimeout
	startupTimeout := cfg.GatewayStartupTimeout
	serverMargin := cfg.GatewayServerTimeoutMargin
	if cfg.Registration != nil {
		if toolTimeout == 0 {
			toolTimeout = cfg.Registration.GatewayToolTimeout
		}
		if startupTimeout == 0 {
			startupTimeout = cfg.Registration.GatewayStartupTimeout
		}
		if serverMargin == 0 {
			serverMargin = cfg.Registration.GatewayServerTimeoutMargin
		}
	}

	bin := cfg.Binary
	if bin == "" {
		if exe, berr := os.Executable(); berr == nil {
			bin = exe
		}
	}

	adapters := cfg.Adapters
	if adapters == nil {
		adapters = NewAdapters()
	}

	var absReceiptsDir string
	if cfg.GatewayReceiptsDir != "" {
		absReceiptsDir, err = filepath.Abs(cfg.GatewayReceiptsDir)
		if err != nil {
			return res, err
		}
		if err := checkGatewayReceiptsDir(absReceiptsDir, absStateRoot); err != nil {
			return res, err
		}
	}

	var gwRunCfg *MCPGatewayRunConfig
	if cfg.ResolverFactory != nil || cfg.RequireGateway {
		gwRunCfg = &MCPGatewayRunConfig{
			Required:               cfg.RequireGateway,
			Binding:                slices.Clone(cfg.GatewayBinding),
			OmitBindingFromJournal: cfg.GatewayOmitBindingFromJournal,
			ToolTimeout:            toolTimeout,
			StartupTimeout:         startupTimeout,
			ServerTimeoutMargin:    serverMargin,
			ReceiptsDir:            absReceiptsDir,
			InventoryProofMode:     cfg.GatewayInventoryProofMode,
			ReceiptRedaction:       cfg.GatewayReceiptRedaction,
			TokenEnvVar:            cfg.GatewayTokenEnvVar,
			LaunchConfigDir:        cfg.GatewayLaunchConfigDir,
			LaunchConfigPrefix:     cfg.GatewayLaunchConfigPrefix,
			inheritJournalPolicy:   cfg.ResumeRunID != "",
			explicitRequiredSet:    cfg.RequireGateway,
			explicitBindingSet:     !isNullOrWhitespaceBinding(cfg.GatewayBinding),
		}
	}

	verbLine := cfg.VerbLine
	if verbLine == nil && bin != "" {
		if cfg.NamedBinary {
			verbLine = func(run RunID, verb string, args ...string) string {
				return wfLine(bin, absStateRoot, run, verb, args...)
			}
		} else {
			verbLine = func(run RunID, verb string, args ...string) string {
				return multiVerbLine(bin, absStateRoot, run, verb, args...)
			}
		}
	}

	runDirFn := func(r RunID) string {
		return filepath.Join(absStateRoot, "runs", string(r))
	}

	cleanEnvFn := func(k string) string {
		return envValue(cleanEnv, k)
	}
	var runSeq int
	newIsolatedEngine := func(includeCreateOpts bool) *Engine {
		opts := EngineOptions{
			Defs:                  []*Def{def},
			Workspace:             absWS,
			StateRoot:             absStateRoot,
			Binary:                bin,
			RunDir:                runDirFn,
			VerbLine:              verbLine,
			ChildLive:             adapterChildLive,
			HeadlessProcess:       cfg.HeadlessProcess,
			MCPGatewayConfig:      gwRunCfg,
			MCPGatewayReceiptsDir: absReceiptsDir,
			env:                   cleanEnvFn,
		}
		if cfg.HeadlessProcess != nil {
			opts.HeadlessCheck = func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			}
		}
		if verbLine != nil {
			opts.SubmitLine = func(run RunID, token string) string {
				return verbLine(run, "submit", "--token", token, "--output", "<file>")
			}
			opts.SettleLine = func(run RunID, effect int64) string {
				return verbLine(run, "settle", "--effect", strconv.FormatInt(effect, 10), "<settlement>")
			}
			opts.AnswerLine = func(run RunID, gate string) string {
				return verbLine(run, "answer", "--gate", gate, "--value", "<value>")
			}
		}
		if includeCreateOpts {
			runSeq++
			opts.Harness = "generic"
			opts.PagedPrompts = pagedPrompts
			opts.RunBudget = budget
			opts.Headless = cfg.Headless
			opts.ParentLink = cfg.ParentLink.Clone()
			opts.Tags = maps.Clone(cfg.Tags)
			if len(def.runKey) == 0 {
				parsedID, perr := ParseRunID(def.name + "-iso-" + newHandle()[:12])
				if perr == nil {
					opts.RunID = parsedID
				}
			}
		}
		return NewEngine(FileJournal(absStateRoot), adapters, opts).(*Engine)
	}

	var runID RunID
	if cfg.ResumeRunID != "" {
		if err := validRunID(cfg.ResumeRunID); err != nil {
			return res, fmt.Errorf("%w: RunIsolated invalid ResumeRunID %q: %v", ErrRejected, cfg.ResumeRunID, err)
		}
		if !journalExists(absStateRoot, cfg.ResumeRunID) {
			return res, fmt.Errorf("%w: %s", ErrUnknownRun, cfg.ResumeRunID)
		}
		inspectEng := newIsolatedEngine(false)
		started := inspectEng.peekRunStarted(cfg.ResumeRunID)
		if started == nil {
			return res, fmt.Errorf("%w: %s", ErrUnknownRun, cfg.ResumeRunID)
		}
		if started.Def != def.name {
			return res, fmt.Errorf("%w: RunIsolated ResumeRunID %s belongs to definition %s, want %s", ErrUnknownDef, cfg.ResumeRunID, started.Def, def.name)
		}
		runID = cfg.ResumeRunID
		res.RunID = runID
		res.StateDir = absStateRoot
		if cfg.ResumeStopped {
			st, stErr := inspectEng.Status(runID)
			if stErr != nil {
				return res, stErr
			}
			if st.Stopped {
				resumeEng := newIsolatedEngine(false)
				if cfg.Budget != nil {
					b := *cfg.Budget
					resumeEng.opts.ResumeBudget = &BudgetChange{
						Turns:  &b.Turns,
						Tokens: &b.Tokens,
						Wall:   &b.Wall,
					}
				}
				if rerr := resumeEng.Resume(runID); rerr != nil {
					if urep, uerr := inspectEng.Usage(runID); uerr == nil {
						res.Usage = urep
					}
					return res, rerr
				}
			}
		}
	} else {
		createEng := newIsolatedEngine(true)
		var cerr error
		runID, cerr = createEng.Run(def, params, options)
		if cerr != nil {
			return res, cerr
		}
		res.RunID = runID
		res.StateDir = absStateRoot
	}

	outWriter := cmp.Or(cfg.Out, io.Discard)
	driver := &RunDriver{
		Run:                           runID,
		Coordinator:                   Coordinator{Program: true},
		Environ:                       cleanEnv,
		SingleShot:                    headlessGroupVerified || cfg.HeadlessProcess != nil,
		Out:                           outWriter,
		Ctx:                           ctx,
		ResolverFactory:               cfg.ResolverFactory,
		RequireGateway:                cfg.RequireGateway,
		GatewayBinding:                slices.Clone(cfg.GatewayBinding),
		GatewayOmitBindingFromJournal: cfg.GatewayOmitBindingFromJournal,
		GatewayDrainTimeout:           cfg.GatewayDrainTimeout,
		GatewayToolTimeout:            toolTimeout,
		GatewayStartupTimeout:         startupTimeout,
		GatewayServerTimeoutMargin:    serverMargin,
		GatewayReceiptsDir:            absReceiptsDir,
		GatewayInventoryProofMode:     cfg.GatewayInventoryProofMode,
		GatewayReceiptRedaction:       cfg.GatewayReceiptRedaction,
		GatewayTokenEnvVar:            cfg.GatewayTokenEnvVar,
		GatewayLaunchConfigDir:        cfg.GatewayLaunchConfigDir,
		GatewayLaunchConfigPrefix:     cfg.GatewayLaunchConfigPrefix,
	}

	populateIsolatedResult := func() {
		if runID == "" {
			return
		}
		readEng := newIsolatedEngine(false)
		if urep, uerr := readEng.Usage(runID); uerr == nil {
			res.Usage = urep
		}
		if res.Outcome == "" {
			if st, stErr := readEng.Status(runID); stErr == nil {
				res.Outcome = st.Outcome
			}
		}
	}

	drainTimeout := driver.effectiveDrainTimeout()
	teardown := func(stopReason string) {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), drainTimeout)
		defer cancel()
		freshEng := newIsolatedEngine(false)
		if stopReason != "" {
			if driver.ownedGateway != nil {
				freshEng.opts.MCPGateway = driver.ownedGateway
			}
			_ = freshEng.stopWithCtx(cleanupCtx, runID, stopReason)
		}
		_ = driver.Close(cleanupCtx, freshEng)
	}
	closed := false
	defer func() {
		if !closed {
			teardown("")
		}
	}()

	poll := cfg.Poll
	if poll <= 0 {
		poll = 50 * time.Millisecond
	}

	for {
		if err := ctx.Err(); err != nil {
			closed = true
			teardown("isolated run context cancelled")
			populateIsolatedResult()
			return res, err
		}
		stepEng := newIsolatedEngine(false)
		state, serr := driver.Step(stepEng)
		if serr != nil {
			closed = true
			if ctx.Err() != nil {
				teardown("isolated run context cancelled")
				populateIsolatedResult()
				return res, ctx.Err()
			}
			teardown("isolated run driver error")
			populateIsolatedResult()
			return res, serr
		}

		switch state {
		case DriveSucceeded, DriveEnded:
			closed = true
			teardown("")
			j := FileJournal(absStateRoot)
			unlock, lerr := j.Lock(runID)
			if lerr != nil {
				populateIsolatedResult()
				return res, lerr
			}
			records, rerr := j.Records(runID)
			unlock()
			if rerr != nil {
				populateIsolatedResult()
				return res, rerr
			}
			var ended *RunEndedData
			for i := len(records) - 1; i >= 0; i-- {
				if records[i].Kind == JournalRunEnded && records[i].Instance == "" {
					var ed RunEndedData
					if uerr := json.Unmarshal(records[i].Data, &ed); uerr != nil {
						populateIsolatedResult()
						return res, uerr
					}
					ended = &ed
					break
				}
			}
			if ended != nil {
				res.Outcome = ended.Outcome
				res.Terminal = ended.Terminal
				if len(ended.Result) > 0 {
					if derr := DecodeRunValue(records, runDirFn(runID), ended.Result, &res.Value); derr != nil {
						populateIsolatedResult()
						return res, derr
					}
					res.HasValue = true
				}
			} else if st, stErr := stepEng.Status(runID); stErr == nil {
				res.Outcome = st.Outcome
			}
			populateIsolatedResult()
			return res, nil

		case DrivePaused:
			if cfg.OnPause == nil {
				closed = true
				teardown("isolated run paused without OnPause handler")
				populateIsolatedResult()
				return res, ErrIsolatedPaused
			}
			if perr := cfg.OnPause(ctx, slices.Clone(driver.Paused)); perr != nil {
				closed = true
				teardown("isolated run aborted by OnPause")
				populateIsolatedResult()
				return res, perr
			}
			// Keep embedded Mode A listener alive and immediately step again.
			continue
		}

		t := time.NewTimer(poll)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			closed = true
			teardown("isolated run context cancelled")
			populateIsolatedResult()
			return res, ctx.Err()
		}
	}
}
