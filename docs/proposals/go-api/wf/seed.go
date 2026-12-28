package wf

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/internal/safefs"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

// DefaultForkMin is drive's --fork-min when the flag is not given: three
// units, where a seed starts to pay (below it the seed's own turns cost
// more than its copies save). A seed is sent with the same tool definitions
// as its copies, because those lead the prefix the copies read from cache,
// so nothing can take its tools away before its model calls: it is kept
// from using them by its permission mode and its own hook, and whether
// that held is known only from its stream afterwards. drive's
// --seed-fork=false is for where that is not acceptable.
const DefaultForkMin = 3

// seedWait is how long SeedShared may take in all: its wait for the run's
// lock, its seeds' turns and the record of their ends. It is capped at
// half the hand-out window, so the units the seeds were started for are
// still theirs to spawn afterwards.
var seedWait = 40 * time.Second

// seedAfterStart, when set, runs after each seed's start, under the lock,
// and fails the cycle with what it returns (a test seam).
var seedAfterStart func() error

// effectiveToolSig returns s's harness-aware prompt-prefix signature: ToolSig
// when recorded, or the prefix key computed from legacy NoMCP/MCPConfig/
// DisallowedTools fields for historical journals.
func (s HeadlessSeedData) effectiveToolSig() string {
	if s.ToolSig != "" {
		return s.ToolSig
	}
	var legacy ToolPolicy
	switch {
	case s.NoMCP && s.MCPConfig != "":
		legacy.MCP = MCPPolicy{Mode: MCPModeOnly, Config: s.MCPConfig}
	case s.NoMCP:
		legacy.MCP = MCPPolicy{Mode: MCPModeNone}
	case s.MCPConfig != "":
		legacy.MCP = MCPPolicy{Mode: MCPModeAdd, Config: s.MCPConfig}
	}
	legacy.DisallowedTools = s.DisallowedTools
	return toolPolicyPrefixKey(legacy, harness.HeadlessFor(s.Harness))
}

// samePool reports whether seed s belongs to the same bridge/shard pool as d
// (every field that shapes the prefix, sandbox mode, and session store,
// ignoring Shard index).
func (s HeadlessSeedData) samePool(d HeadlessSeedData) bool {
	return s.Shared == d.Shared && s.ForkOf == d.ForkOf && s.Harness == d.Harness && s.Model == d.Model && s.Effort == d.Effort &&
		s.Workspace == d.Workspace && s.Program == d.Program && s.Home == d.Home &&
		s.effectiveToolSig() == d.effectiveToolSig() && s.Sandbox == d.Sandbox
}

// sameLaunch reports whether a child launched as d describes can be a copy
// of seed s at the exact Shard index.
func (s HeadlessSeedData) sameLaunch(d HeadlessSeedData) bool {
	return s.Shard == d.Shard && s.samePool(d)
}

// seedOf is the run's seed for a launch like want, and whether one was
// reserved at all; its latest record wins.
func (st *runState) seedOf(want HeadlessSeedData) (HeadlessSeedData, bool) {
	for i := len(st.seeds) - 1; i >= 0; i-- {
		if st.seeds[i].sameLaunch(want) {
			return st.seeds[i], true
		}
	}
	return HeadlessSeedData{}, false
}

// poolSeedsOf returns the latest HeadlessSeedData record per Shard index for
// the bridge/shard pool matching want, ordered by Shard ascending.
func (st *runState) poolSeedsOf(want HeadlessSeedData) []HeadlessSeedData {
	if st == nil || len(st.seeds) == 0 {
		return nil
	}
	var out []HeadlessSeedData
	var seen map[int]bool
	for i := len(st.seeds) - 1; i >= 0; i-- {
		sd := st.seeds[i]
		if !sd.samePool(want) {
			continue
		}
		if seen == nil {
			seen = map[int]bool{}
		}
		if seen[sd.Shard] {
			continue
		}
		seen[sd.Shard] = true
		out = append(out, sd)
	}
	slices.SortFunc(out, func(a, b HeadlessSeedData) int {
		if a.Shard < b.Shard {
			return -1
		}
		if a.Shard > b.Shard {
			return 1
		}
		return 0
	})
	return out
}

var testForkOverrides map[string]harness.Forker

// forks reports whether a child of harness target can be started as a copy
// of a seed session: the adapter's own launch, where its Forker says so.
// A launch of the user's own, and a paged run, never fork.
func (c *cycle) forks(target string) harness.Forker {
	if c.st.started.PagedPrompts || c.headless().customCmd(target) != nil {
		return nil
	}
	norm := normalizeHarness(target)
	if fk, ok := testForkOverrides[norm]; ok {
		return fk
	}
	if hl := harness.HeadlessFor(norm); hl != nil {
		return hl.Fork()
	}
	return nil
}

// seedLaunch is a reserved seed session, started under the lock that
// reserved it.
type seedLaunch struct {
	data          HeadlessSeedData
	fork          harness.Forker
	env           []string
	dir           string
	expectedInit  *harness.InitSnapshot
	crossModel    bool
	writable      bool
	mcpCheck      bool
	runDir        string
	cfgDir        string
	cfgPrefix     string
	gwDirID       string
	cleanupTmpDir string
	proc          HeadlessStartedData // "" Status: its start failed, and data.Detail says how
}

// withRunBy is withRun whose wait for the run's lock ends at by, where the
// journal's lock waits at all; a wait the engine was already given a
// shorter limit for keeps it.
func (e *Engine) withRunBy(run RunID, by time.Time, f func(c *cycle) error) error {
	return e.withRunModeBy(run, by, false, nil, nil, f)
}

// SeedShared starts a 1-turn cross-model/cross-effort bridge seed session for
// every ForkFrom upstream group that at least min of the units handed out with
// claims share and the run has reserved no seed for, waits for them to end,
// and records each. It returns the sessions of those that ended ready to be
// copied: SpawnOptions.Seeds.
//
// A unit counts once, by its current claim, when its fork plan targets an
// upstream ForkFrom session; it counts with the units whose children would be
// launched alike (HeadlessSeedData). Units whose harness cannot fork, that
// have no compatible ForkFrom upstream session, or whose model and effort
// already match the upstream session count for nothing.
//
// Each bridge seed is reserved in the journal and started under one hold of
// the run's lock, as a unit's child is: a stop or an end committed before it
// starts no seed, and no other caller starts one for the same launch. A seed
// whose end is never recorded (a crash, a lock held too long) stays reserved:
// its units fall back to direct or fresh launches, and no second bridge seed
// is paid for.
//
// The whole call ends within seedWait, lock waits included: a seed still
// running then is stopped, and an end the lock did not let it record by
// then is left unrecorded. An error is the engine's own, a held run lock
// among them; the units are then started without bridge seeds.
func (e *Engine) SeedShared(run RunID, claims []string, min int, co Coordinator, environ []string) ([]string, error) {
	return e.seedShared(context.Background(), run, claims, min, co, environ)
}

func (e *Engine) seedShared(ctx context.Context, run RunID, claims []string, min int, co Coordinator, environ []string) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if min <= 0 || len(claims) == 0 {
		return nil, nil
	}
	wait := seedWait
	if w := e.opts.HandOutWindow / 2; w > 0 && w < wait {
		wait = w
	}
	from := time.Now()
	if dl, ok := ctx.Deadline(); ok {
		rem := dl.Sub(from)
		if rem <= 0 {
			return nil, ctx.Err()
		}
		if rem < wait {
			wait = rem
		}
	}
	// No seed is reserved or started after startBy: one started later
	// would have no time for its turn.
	by, turnBy, startBy := from.Add(wait), from.Add(wait*3/4), from.Add(wait/4)
	if !time.Now().Before(startBy) {
		return nil, nil
	}
	var pendingUp map[string]bool
	anySharded := false
	_ = e.withReadOnly(run, func(c *cycle) error {
		if c.st.ended || c.st.paused || !defsHaveForkFrom([]*Def{c.st.def}) {
			return nil
		}
		for _, claim := range claims {
			in, u, ok := c.st.unitByName(c.unitByClaim(claim))
			if !ok || u.ChildHarness == "" || c.resolveForkPlan(in, u, claim).kind != forkPlanUpstream {
				continue
			}
			if c.effectiveForkShardSize(in) > 0 {
				anySharded = true
			}
			if upUnit := c.pendingForkUpstreamUnit(in); upUnit != "" {
				if pendingUp == nil {
					pendingUp = map[string]bool{}
				}
				pendingUp[upUnit] = true
			}
		}
		return nil
	})
	if len(claims) < min && !anySharded {
		return nil, nil
	}
	if len(pendingUp) > 0 {
		drainWait := wait / 8
		if drainWait > headlessExitDrainBound {
			drainWait = headlessExitDrainBound
		}
		e.drainHeadlessUnitsCtx(ctx, run, pendingUp, drainWait, false)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	var launches []*seedLaunch
	p := e.headlessProcessForLaunch("", "", "", e.trustedRoots(run)...)
	revokeLaunchGW := func(l *seedLaunch, reason string, exited bool) {
		if l.data.LaunchID != "" && e.opts.MCPGateway != nil {
			_ = e.opts.MCPGateway.RevokeLaunch(withGatewayRunID(ctx, string(run)), l.data.LaunchID, reason)
			e.markGatewayLaunchRevoked(l.data.LaunchID)
		}
		if l.gwDirID != "" {
			cleanupGatewayLaunchFilesAt(l.runDir, l.cfgDir, l.cfgPrefix, l.gwDirID, exited)
		}
		if exited && l.cleanupTmpDir != "" && e.opts.HeadlessProcess != nil {
			_ = os.RemoveAll(l.cleanupTmpDir)
			l.cleanupTmpDir = ""
		}
	}
	err := e.withRunBy(run, by, func(c *cycle) error {
		c.runCtx = ctx
		c.requireLiveGateway = true
		rDir := c.gatewayRunDir()
		if c.st.ended || c.st.paused || rDir == "" || p.Sandboxed() != "" || c.headless().problem() != nil {
			return nil
		}
		if err := c.checkGatewayBinding(true); err != nil {
			return err
		}
		gwActive := c.gatewayActive()
		if gwActive {
			if err := c.ensureGatewayRunOpen(ctx); err != nil {
				return err
			}
		}
		type group struct {
			n         int
			sameModel bool
			shardSize int
			first     seedLaunch
			labels    []string
		}
		addGroup := func(groups []*group, data HeadlessSeedData, fork harness.Forker, env []string, dir string, expectedInit *harness.InitSnapshot, sameModel, crossModel, writable bool, shardSize int, unitLabels []string) []*group {
			if shardSize <= 0 {
				if _, reserved := c.st.seedOf(data); reserved {
					return groups
				}
			}
			i := 0
			for ; i < len(groups) && !groups[i].first.data.samePool(data); i++ {
			}
			if i < len(groups) {
				groups[i].n++
				groups[i].shardSize = minPos(groups[i].shardSize, shardSize)
				groups[i].labels = intersectSortedLabels(groups[i].labels, unitLabels)
				groups[i].first.writable = groups[i].first.writable && writable
				return groups
			}
			return append(groups, &group{
				n:         1,
				sameModel: sameModel,
				shardSize: shardSize,
				first:     seedLaunch{data: data, fork: fork, env: env, dir: dir, expectedInit: expectedInit, crossModel: crossModel, writable: writable},
				labels:    unitLabels,
			})
		}
		var groups []*group
		seen := map[string]bool{}
		for _, claim := range claims {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !time.Now().Before(startBy) {
				return nil // each unit's login check and render take time
			}
			in, u, ok := c.st.unitByName(c.unitByClaim(claim))
			if !ok || u.ChildHarness == "" || seen[u.Name] || c.resolveForkPlan(in, u, claim).kind != forkPlanUpstream {
				continue
			}
			seen[u.Name] = true
			target := u.ChildHarness
			fork, hl := c.forks(target), harness.HeadlessFor(target)
			d := c.dispatchForOffer(in, u, claim)
			if fork == nil || hl == nil {
				continue
			}
			if gwActive {
				if err := checkGatewayHarnessCapabilities(c.headless(), target, hl); err != nil {
					if c.gatewayRequired() {
						return err
					}
					continue
				}
			}
			if d.Model != "" && validateModelName(d.Model) != "" {
				continue
			}
			if d.Effort != "" && !slices.Contains(dispatchEfforts, d.Effort) {
				continue
			}
			forkMeta := fork.Meta()
			hasForkFrom := effectiveForkFromNode(c.st, in) != nil && (!d.Writable || forkMeta.WritableFork)
			if !hasForkFrom {
				continue
			}
			eff, err := c.effectiveToolPolicy(in, true)
			if err != nil {
				continue
			}
			logicalEff := eff
			if gwActive && eff.MCP.Mode != MCPModeNone {
				gw := c.e.opts.MCPGateway
				if gw == nil {
					if c.gatewayRequired() {
						return fmt.Errorf("%w: seed: run %s has no active MCP gateway client", ErrGatewayBindingChanged, c.run)
					}
					continue
				}
				gwFilter := mcpgw.ToolFilter{
					AllowedTools:    slices.Clone(eff.AllowedTools),
					DisallowedTools: slices.Clone(eff.DisallowedTools),
				}
				previewMeta := c.buildGatewayLaunchMeta(in, u, "", claim, target, d.Model, true, true, false, false, d.Writable, nil)
				previewDigest, previewServers, err := gw.PreviewCatalog(c.gatewayCtx(ctx), previewMeta, gwFilter)
				if err != nil {
					if c.gatewayRequired() {
						return fmt.Errorf("seed: preview MCP gateway catalog: %w", err)
					}
					continue
				}
				logicalEff = logicalGatewayToolPolicy(eff, previewDigest, previewServers)
			}
			toolSig := toolPolicyPrefixKey(logicalEff, hl)
			dir := c.workspace()
			if dir == "" {
				dir = c.e.opts.StateRoot
			}
			parent := u.HandSession
			if parent == "" {
				parent = "wf-" + claim
			}
			env := append(childEnv(environ, c.headless(), target, hl, "", c.gatewayTokenEnvVar()), harness.ParentVar+"="+normalizeHarness(co.Harness)+":"+parent)
			verifiedVer, err := versionLaunch(c.headless(), target, hl, env, dir, c.e.opts.HeadlessProcess != nil)
			if err != nil {
				continue // the unit's own spawn reports the version problem
			}
			verified, err := subscriptionLaunch(c.headless(), target, hl, env, dir)
			if err != nil {
				continue // the unit's own spawn reports the login
			}
			if verified == "" {
				verified = verifiedVer
			}
			program := c.resolveHeadlessProgram(target, hl, env, verified)
			if program == "" || !c.forkSupportedForProgram(target, fork, program, env, dir) {
				continue
			}
			home := envValue(env, hl.Spec().Env.LoginHomeVar)
			_, _, unitLabels := c.st.pinnedUnitIdentity(in, u.Name, in.Cur)
			if up, upOK := c.resolveForkUpstream(in); upOK && up.matchesContext(target, c.workspace(), program, home) {
				sameModel := d.Model == up.Model && d.Effort == up.Effort && toolSig == up.ToolSig
				rawShardSize := c.effectiveForkShardSize(in)
				shardingActive := rawShardSize > 0 && forkMeta.SharedCacheKeyForks && fork.Bridge() != nil
				unitShardSize := 0
				if shardingActive {
					unitShardSize = minPos(rawShardSize, c.effectiveMaxConcurrentForks(in))
				}
				if sameModel && !shardingActive {
					continue // same model, effort, and tool prefix without sharding: SpawnWith forks upstream directly
				}
				canBridge := (sameModel && shardingActive) || (!sameModel && forkMeta.CrossModel && fork.Bridge() != nil)
				if canBridge && c.forkSessionExists(fork, env, c.workspace(), up.Session) {
					var expInit *harness.InitSnapshot
					if toolSig == up.ToolSig && up.Init.Observed {
						snap := up.Init
						expInit = &snap
					}
					seedSandbox := c.effectiveSeedSandbox(in)
					canon := eff.Canonical()
					data := HeadlessSeedData{
						ForkOf:          up.Session,
						ForkBaseline:    up.CumulativeUsage,
						Harness:         target,
						Model:           d.Model,
						Effort:          d.Effort,
						Workspace:       c.workspace(),
						Program:         program,
						Home:            home,
						NoMCP:           logicalEff.MCP.DisablesLoginHome(),
						MCPConfig:       logicalEff.MCP.ConfigPath(),
						DisallowedTools: canon.DisallowedTools,
						MinMCPTools:     canon.MinMCPTools,
						ToolSig:         toolSig,
						Tools:           cloneToolPolicyPtr(&eff),
						Sandbox:         seedSandbox,
					}
					groups = addGroup(groups, data, fork, env, dir, expInit, sameModel, d.Model != up.Model || d.Effort != up.Effort, d.Writable, unitShardSize, unitLabels)
				}
			}
		}
		for _, g := range groups {
			if err := ctx.Err(); err != nil {
				return err
			}
			existingPool := c.st.poolSeedsOf(g.first.data)
			byShard := make(map[int]HeadlessSeedData, len(existingPool))
			poolSessions := map[string]bool{}
			if g.sameModel && g.first.data.ForkOf != "" {
				poolSessions[g.first.data.ForkOf] = true
			}
			for _, sd := range existingPool {
				byShard[sd.Shard] = sd
				if !sd.Reserved && sd.OK && sd.Session != "" {
					poolSessions[sd.Session] = true
				}
			}
			activeOnPool := 0
			if len(poolSessions) > 0 {
				for _, id := range c.st.order {
					other := c.st.insts[id]
					if other == nil || other.Settled || other.Unit == nil || !other.Unit.State.live() || seen[other.Unit.Name] {
						continue
					}
					if hs := effectiveHeadlessOf(other.Unit); hs != nil && poolSessions[hs.ForkOf] {
						activeOnPool++
					}
				}
			}
			var startShard, totalParentsNeeded int
			if g.sameModel {
				if g.shardSize <= 0 {
					continue
				}
				totalParentsNeeded = (activeOnPool + g.n + g.shardSize - 1) / g.shardSize
				if totalParentsNeeded > maxForkShards {
					totalParentsNeeded = maxForkShards
				}
				if totalParentsNeeded <= 1 {
					continue
				}
				startShard = 1
			} else {
				if g.n < min && (g.shardSize <= 0 || activeOnPool+g.n <= g.shardSize) {
					continue
				}
				totalParentsNeeded = 1
				if g.shardSize > 0 {
					totalParentsNeeded = max(1, (activeOnPool+g.n+g.shardSize-1)/g.shardSize)
					if totalParentsNeeded > maxForkShards {
						totalParentsNeeded = maxForkShards
					}
				}
				startShard = 0
			}
			for shardIdx := startShard; shardIdx < totalParentsNeeded; shardIdx++ {
				if err := ctx.Err(); err != nil {
					return err
				}
				if _, exists := byShard[shardIdx]; exists {
					continue
				}
				if !time.Now().Before(startBy) {
					break
				}
				tokenVar := c.gatewayTokenEnvVar()
				cfgDir, cfgPrefix := c.gatewayLaunchConfigLocation(rDir)
				l := g.first
				l.runDir = rDir
				l.cfgDir = cfgDir
				l.cfgPrefix = cfgPrefix
				l.data.Shard = shardIdx
				l.data.Labels = slices.Clone(g.labels)
				l.data.Tools = cloneToolPolicyPtr(g.first.data.Tools)
				hl := harness.HeadlessFor(l.data.Harness)
				l.data.Session = hl.SessionID("")
				stem := l.data.Session
				if stem == "" {
					stem = newHandle()
				}
				var seedPolicy ToolPolicy
				if l.data.Tools != nil {
					seedPolicy = l.data.Tools.Clone()
				} else {
					switch {
					case l.data.NoMCP && l.data.MCPConfig != "":
						seedPolicy.MCP = MCPPolicy{Mode: MCPModeOnly, Config: l.data.MCPConfig}
					case l.data.NoMCP:
						seedPolicy.MCP = MCPPolicy{Mode: MCPModeNone}
					case l.data.MCPConfig != "":
						seedPolicy.MCP = MCPPolicy{Mode: MCPModeAdd, Config: l.data.MCPConfig}
					}
					seedPolicy.DisallowedTools = l.data.DisallowedTools
					seedPolicy.MinMCPTools = l.data.MinMCPTools
				}
				launchSeedPolicy := seedPolicy
				var seedGWToken string
				if gwActive {
					if seedPolicy.MCP.Mode != MCPModeNone {
						gwFilter := mcpgw.ToolFilter{
							AllowedTools:    slices.Clone(seedPolicy.AllowedTools),
							DisallowedTools: slices.Clone(seedPolicy.DisallowedTools),
						}
						previewMeta := c.buildGatewayLaunchMeta(nil, nil, "", "", l.data.Harness, l.data.Model, true, true, false, false, l.writable, l.data.Labels)
						previewDigest, previewServers, err := c.e.opts.MCPGateway.PreviewCatalog(c.gatewayCtx(ctx), previewMeta, gwFilter)
						if err != nil {
							if c.gatewayRequired() {
								return fmt.Errorf("seed: preview MCP gateway launch: %w", err)
							}
							continue
						}
						gwLaunchID, proofSeed, err := mcpgw.MintCommittedLaunch(previewDigest, previewServers)
						if err != nil {
							if c.gatewayRequired() {
								return fmt.Errorf("seed: mint MCP gateway launch: %w", err)
							}
							continue
						}
						l.gwDirID = gwLaunchID
						seedMeta := c.buildGatewayLaunchMeta(nil, nil, gwLaunchID, "", l.data.Harness, l.data.Model, true, true, false, false, l.writable, l.data.Labels)
						seedMeta.ProofSeed = proofSeed
						reg, err := c.e.opts.MCPGateway.RegisterLaunch(c.gatewayCtx(ctx), seedMeta, gwFilter)
						if err != nil {
							if c.gatewayRequired() {
								return fmt.Errorf("seed: register MCP gateway launch: %w", err)
							}
							continue
						}
						if !mcpgw.MatchesCommittedLaunch(gwLaunchID, proofSeed, reg.CatalogDigest, reg.Servers) {
							nextDigest, nextServers := reg.CatalogDigest, slices.Clone(reg.Servers)
							_ = c.e.opts.MCPGateway.RevokeLaunch(c.gatewayCtx(ctx), gwLaunchID, "rebind seed committed launch digest")
							c.e.markGatewayLaunchRevoked(gwLaunchID)
							gwLaunchID, proofSeed, err = mcpgw.MintCommittedLaunch(nextDigest, nextServers)
							if err != nil {
								if c.gatewayRequired() {
									return fmt.Errorf("seed: mint rebound MCP gateway launch: %w", err)
								}
								continue
							}
							l.gwDirID = gwLaunchID
							seedMeta = c.buildGatewayLaunchMeta(nil, nil, gwLaunchID, "", l.data.Harness, l.data.Model, true, true, false, false, l.writable, l.data.Labels)
							seedMeta.ProofSeed = proofSeed
							reg, err = c.e.opts.MCPGateway.RegisterLaunch(c.gatewayCtx(ctx), seedMeta, gwFilter)
							if err != nil {
								if c.gatewayRequired() {
									return fmt.Errorf("seed: register rebound MCP gateway launch: %w", err)
								}
								continue
							}
						}
						seedGWToken = reg.Token
						l.data.LaunchID = gwLaunchID
						l.data.GatewayCatalogDigest = reg.CatalogDigest
						l.data.GatewayServers = slices.Clone(reg.Servers)
						l.data.GatewayInstanceID = reg.InstanceID
						l.data.GatewayLiveAddr = reg.LiveAddr
						var mcpCfgPath string
						if len(reg.Servers) > 0 {
							mcpCfgPath, err = writeGatewayLaunchMCPConfigAt(rDir, cfgDir, cfgPrefix, tokenVar, gwLaunchID, reg.Servers, reg.ServerURLs)
							if err != nil {
								revokeLaunchGW(&l, "failed to write seed MCP config", true)
								if c.gatewayRequired() {
									return fmt.Errorf("seed: write MCP gateway config: %w", err)
								}
								continue
							}
						}
						launchSeedPolicy = launchGatewayToolPolicy(seedPolicy, mcpCfgPath, reg.Servers, true)
						logicalSeed := logicalGatewayToolPolicy(seedPolicy, reg.CatalogDigest, reg.Servers)
						l.data.NoMCP = logicalSeed.MCP.DisablesLoginHome()
						l.data.MCPConfig = logicalSeed.MCP.ConfigPath()
						l.data.ToolSig = toolPolicyPrefixKey(logicalSeed, hl)
					} else {
						l.gwDirID = "L" + c.e.opts.Nonce()
						l.data.LaunchDirID = l.gwDirID
					}
				}
				tmpDir, setTmpEnv, cleanupTmp, err := resolveChildTmpDir(cmp.Or(c.e.opts.StateRoot, rDir), c.headless().tmpDir(), hl.Spec().Env.TmpDirSocketReserve)
				if err != nil {
					revokeLaunchGW(&l, "seed tmp-dir resolution failed", true)
					if c.gatewayRequired() {
						return err
					}
					continue
				}
				cleanupTmpArg := ""
				if cleanupTmp && tmpDir != "" {
					cleanupTmpArg = tmpDir
				}
				cleanSeedTmp := func() {
					if cleanupTmpArg != "" {
						_ = os.RemoveAll(cleanupTmpArg)
						cleanupTmpArg = ""
					}
				}
				if setTmpEnv {
					l.env = append(harness.ScrubbedEnv(l.env, []string{"TMPDIR"}), "TMPDIR="+tmpDir)
				}
				initPol := buildInitPolicy(c.headless(), l.data.Harness, hl, launchSeedPolicy, l.expectedInit, "fork", l.crossModel)
				l.mcpCheck = initPol.active()
				launchCtx := makeLaunchContext(c.headless(), l.data.Harness, hl, l.data.Program, l.env, l.dir, c.e.opts.HeadlessProcess != nil)
				hsBase := harness.HeadlessSpawn{
					Model:         l.data.Model,
					Effort:        l.data.Effort,
					Session:       l.data.Session,
					Workspace:     c.workspace(),
					StateDir:      c.e.opts.StateRoot,
					TmpDir:        tmpDir,
					WF:            c.e.opts.Binary,
					Mode:          harness.LaunchBridgeSeed,
					ParentSession: l.data.ForkOf,
					TraceDir:      mcpGatewayTraceDir(rDir),
				}
				if gwActive {
					hsBase.LaunchDir = mcpGatewayLaunchDir(rDir, l.gwDirID)
					hsBase.MCPToolTimeout = c.gatewayToolTimeoutFor(l.data.Harness)
					hsBase.MCPStartupTimeout = c.gatewayStartupTimeoutFor(l.data.Harness)
					if seedGWToken != "" {
						hsBase.MCPTokenEnvVar = tokenVar
					}
				}
				spawnReq := c.headless().applySpawnWithPolicy(l.data.Harness, launchSeedPolicy, hsBase)
				spawnReq.Sandbox = l.data.Sandbox
				plan, err := headlessLaunch(c.headless(), l.data.Harness, hl, launchCtx, spawnReq, c.run, "")
				if err == nil && gwActive {
					err = checkGatewayPlanUnsupported(l.data.Harness, plan.Unsupported)
				}
				if err != nil {
					cleanSeedTmp()
					revokeLaunchGW(&l, "seed launch preflight failed", true)
					if c.gatewayRequired() {
						return err
					}
					continue
				}
				if plan.NoInitEvent {
					initPol = supervisorInitPolicy{}
					l.mcpCheck = false
				}
				argv := plan.Argv
				argv[0] = l.data.Program
				l.data.Argv = boundHeadlessArgv(argv)
				sharedDir := filepath.Join(rDir, "prompt", "shared")
				base := filepath.Join(sharedDir, "seed-"+stem)
				l.data.Out, l.data.ErrLog = base+".stdout", base+".stderr"
				l.data.Reserved = true
				if err := c.emitAs("", "", 0, JournalHeadlessSeeded, 0, l.data); err != nil {
					cleanSeedTmp()
					revokeLaunchGW(&l, "journal seed reservation failed", true)
					return err
				}
				// Started under the lock that reserved it: nothing stops the
				// run between the two.
				launches = append(launches, &l)
				trusted := c.trustedRoots()
				sharedAnchor := safefs.AnchorRoot(sharedDir, trusted...)
				briefFile := base + ".brief"
				briefAnchor := safefs.AnchorRoot(briefFile, trusted...)
				statusFile := base + ".status"
				statusAnchor := safefs.AnchorRoot(statusFile, trusted...)
				err = makeChildLogDir(sharedAnchor, sharedDir)
				var stdin string
				if err == nil {
					stdin = l.fork.Bridge().Prompt()
				}
				if err == nil {
					err = safefs.WriteFileAtomic(briefAnchor, briefFile, []byte(stdin), 0o600, 0o755, false)
				}
				policyPath := ""
				if err == nil && initPol.active() {
					if werr := writeInitPolicyIn(statusAnchor, statusFile, initPol); werr != nil {
						err = werr
					} else {
						policyPath = headlessInitPolicyPath(statusFile)
					}
				} else if err == nil {
					_ = safefs.RemoveTree(statusAnchor, headlessInitPolicyPath(statusFile))
				}
				driverPath := ""
				if err == nil && plan.Driver != nil {
					if werr := writeLaunchDriverIn(statusAnchor, statusFile, *plan.Driver); werr != nil {
						err = werr
					} else {
						driverPath = headlessDriverPath(statusFile)
					}
				} else if err == nil {
					_ = safefs.RemoveTree(statusAnchor, headlessDriverPath(statusFile))
				}
				if err != nil {
					cleanSeedTmp()
					revokeLaunchGW(&l, "seed file preparation failed", true)
					l.data.Detail = err.Error()
					continue
				}
				seedProc := e.headlessProcessForSpawn(initPol.Harness, policyPath, driverPath, cleanupTmpArg, trusted...)
				seedPlanEnv := plan.Env
				if seedGWToken != "" {
					seedPlanEnv = form.BindMCPGatewayTokenEnv(seedPlanEnv, tokenVar, seedGWToken)
				}
				launchEnv := mergeLaunchEnv(l.env, seedPlanEnv)
				pid, start, err := seedProc.Start(argv, launchEnv, l.dir, briefFile, l.data.Out, l.data.ErrLog, statusFile)
				if err != nil {
					cleanSeedTmp()
					revokeLaunchGW(&l, "seed process start failed", true)
					l.data.Detail = fmt.Sprintf("start %s: %v", argv[0], err)
					continue
				}
				l.cleanupTmpDir = cleanupTmpArg
				l.proc = HeadlessStartedData{Harness: l.data.Harness, Pid: pid, Start: start, Session: l.data.Session, ErrLog: l.data.ErrLog, Out: l.data.Out, Status: statusFile, SingleShot: true, MCPCheck: l.mcpCheck}
				if len(plan.Unsupported) > 0 {
					if err := c.emitUnsupportedCapabilities(nil, "", l.data.Harness, plan.Unsupported); err != nil {
						return err
					}
				}
				if seedAfterStart != nil {
					if err := seedAfterStart(); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		// A later reservation or the cycle's own end failed: every seed
		// already started is stopped. Its reservation, if it was written,
		// stands, so it is never copied and never started again.
		for _, l := range launches {
			if l.proc.Status != "" {
				_ = p.Stop(l.proc)
			}
			revokeLaunchGW(l, "seed cycle aborted", l.proc.Status == "" || p.State(l.proc) == HeadlessExited)
		}
		return nil, err
	}
	if len(launches) == 0 {
		return nil, nil
	}
	reserve := wait / 8
	if reserve < 100*time.Millisecond {
		reserve = 100 * time.Millisecond
	}
	if quarter := wait / 4; reserve > quarter {
		reserve = quarter
	}
	drainLimit := by.Add(-reserve)
	turnLimit := turnBy
	if drainLimit.Before(turnLimit) {
		turnLimit = drainLimit
	}
	sleepUntil := func(deadline time.Time) bool {
		d := headlessPoll / 4
		if rem := time.Until(deadline); rem < d {
			d = rem
		}
		if d <= 0 {
			return ctx.Err() == nil
		}
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return ctx.Err() == nil
		case <-ctx.Done():
			return false
		}
	}
	stopped := make([]bool, len(launches))
	anyTimedOut := false
	for {
		if ctx.Err() != nil {
			for i, l := range launches {
				if l.proc.Status != "" && p.State(l.proc) != HeadlessExited && !stopped[i] {
					_ = p.Stop(l.proc)
					stopped[i] = true
				}
				revokeLaunchGW(l, "seed cancelled", l.proc.Status == "" || p.State(l.proc) == HeadlessExited)
			}
			return nil, ctx.Err()
		}
		running := false
		for i, l := range launches {
			if l.proc.Status == "" {
				continue
			}
			state := p.State(l.proc)
			if l.mcpCheck && state != HeadlessExited && !stopped[i] {
				if readLaunchInitEval(l.data.Harness, l.data.Out, l.proc.Status, e.trustedRoots(run)...).hasFault() {
					_ = p.Stop(l.proc)
					stopped[i] = true
					state = p.State(l.proc)
				}
			}
			if state == HeadlessDraining && !stopped[i] {
				_ = p.Stop(l.proc)
				stopped[i] = true
				state = p.State(l.proc)
			}
			if state != HeadlessExited {
				running = true
			}
		}
		if !running {
			break
		}
		if !time.Now().Before(turnLimit) {
			for i, l := range launches {
				if l.proc.Status != "" && p.State(l.proc) != HeadlessExited {
					if !stopped[i] {
						_ = p.Stop(l.proc)
						stopped[i] = true
					}
					l.data.Detail = "the seed did not end its turn in time"
					anyTimedOut = true
				}
			}
			break
		}
		if !sleepUntil(turnLimit) {
			continue
		}
	}
	if anyTimedOut {
		stopWait := wait / 8
		if stopWait > headlessExitDrainBound {
			stopWait = headlessExitDrainBound
		}
		stopBy := time.Now().Add(stopWait)
		if drainLimit.Before(stopBy) {
			stopBy = drainLimit
		}
		for {
			draining := false
			for _, l := range launches {
				if l.proc.Status != "" && p.State(l.proc) != HeadlessExited {
					draining = true
					break
				}
			}
			if !draining || !time.Now().Before(stopBy) || ctx.Err() != nil {
				break
			}
			if !sleepUntil(stopBy) {
				break
			}
		}
	}
	if err := ctx.Err(); err != nil {
		for _, l := range launches {
			if l.proc.Status != "" && p.State(l.proc) != HeadlessExited {
				_ = p.Stop(l.proc)
			}
			revokeLaunchGW(l, "seed cancelled", l.proc.Status == "" || p.State(l.proc) == HeadlessExited)
		}
		return nil, err
	}
	for _, l := range launches {
		l.data.Reserved = false
		exited := l.proc.Status == "" || p.State(l.proc) == HeadlessExited
		revokeLaunchGW(l, "seed completed", exited)
		if l.proc.Status == "" {
			continue
		}
		timedOut := l.data.Detail != ""
		if exited {
			allowDisk := !e.recordedReplay && (e.opts.HeadlessProcess == nil || l.data.Home != "")
			var envFn harness.Env
			if len(l.env) > 0 {
				envFn = func(k string) string { return envValue(l.env, k) }
			} else {
				envFn = headlessHomeEnv(l.data.Harness, l.data.Home)
			}
			var reading harness.HeadlessReading
			if hl := harness.HeadlessFor(normalizeHarness(l.data.Harness)); hl != nil {
				if h := readHeadlessStreamHook; h != nil {
					h(l.data.Harness, l.data.Out)
				}
				reading = hl.ReadStream(harness.StreamReadContext{
					Env:             envFn,
					SessionID:       l.data.Session,
					AllowDiskEnrich: allowDisk,
				}, l.data.Out)
				if l.data.Session == "" {
					l.data.Session = reading.Session
				}
				if hl.Spec().Capabilities.InitMCPStatus.Supported() {
					if snap := hl.ReadInit(l.data.Out).Snapshot(); snap.Observed {
						l.data.Init = &snap
					}
				}
			}
			if delta, raw, ok := normalizeForkedHeadlessUsage(reading, l.data.Harness, l.data.Model, l.data.ForkOf, l.data.ForkBaseline); ok {
				l.data.Usage = &delta
				l.data.CumulativeUsage = &raw
			}
			var initEval initEvalResult
			if l.mcpCheck {
				initEval = readLaunchInitEval(l.data.Harness, l.data.Out, l.proc.Status, e.trustedRoots(run)...)
			}
			switch {
			case initEval.hasFault():
				l.data.OK = false
				l.data.Detail = "mcp init failed: " + formatInitEvalFault("fork", initEval)
			case !timedOut:
				l.data.Detail = reading.Detail
				bridgeDrv := l.fork.Bridge()
				okStream := bridgeDrv != nil && bridgeDrv.VerifyStream(l.data.Out)
				l.data.OK = l.data.Session != "" && okStream
				if !l.data.OK && (l.data.Detail == "" || reading.End == harness.HeadlessEndTurn) {
					exitCode, exitedNonZero := 0, false
					if st, err := readHeadlessStatus(l.proc.Status, e.trustedRoots(run)...); err == nil && st.Exited && st.Code != 0 {
						exitCode, exitedNonZero = st.Code, true
					}
					switch {
					case l.data.Session == "":
						if exitedNonZero {
							l.data.Detail = fmt.Sprintf("bridge exited with status %d without reporting a session id", exitCode)
						} else {
							l.data.Detail = "bridge stream reported no session id"
						}
					case bridgeDrv == nil:
						l.data.Detail = "harness has no bridge verifier"
					case !okStream:
						if exitedNonZero {
							l.data.Detail = fmt.Sprintf("bridge exited with status %d and failed stream verification", exitCode)
						} else {
							l.data.Detail = "bridge stream failed verification"
						}
					}
				}
				if l.data.OK && len(l.data.GatewayServers) > 0 {
					if invErr := verifyOfflineGatewayInventory(l.runDir, string(run), l.data.LaunchID, l.data.GatewayCatalogDigest, l.data.GatewayServers, e.trustedRoots(run)...); invErr != nil {
						l.data.OK = false
						l.data.Detail = invErr.Error()
					}
				}
			}
		}
	}
	var ready []string
	err = ErrRunLocked
	for errors.Is(err, ErrRunLocked) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		// One hold records every end. Under a lock that does not wait, it
		// is asked for again until the call's time is up.
		err = e.withRunBy(run, by, func(c *cycle) error {
			for _, l := range launches {
				if err := c.emitAs("", "", 0, JournalHeadlessSeeded, 0, l.data); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil && !time.Now().Before(by) {
			break
		}
		if err != nil {
			if !sleepUntil(by) {
				return nil, ctx.Err()
			}
		}
	}
	if err != nil {
		return nil, err // the seeds stay reserved: never copied, never started again
	}
	for _, l := range launches {
		if l.data.OK {
			ready = append(ready, l.data.Session)
		}
	}
	return ready, nil
}

func intersectSortedLabels(a, b []string) []string {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	var out []string
	for _, s := range a {
		if slices.Contains(b, s) {
			out = append(out, s)
		}
	}
	return out
}
