package harness

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/alepar/super/form"
)

// agy is the adapter for the Antigravity CLI, agy 1.5.12. A child is a
// subagent conversation the coordinator starts with its invoke_subagent tool;
// it runs inside the coordinator's own agy process. In every command's shell
// ANTIGRAVITY_CONVERSATION_ID is the caller's own conversation id, a child's
// its own. The shell has no parent marker, so the
// environment never tells a child from its coordinator: only agy's own
// records can. Identity is cooperative: the same OS user can edit those
// records, so it catches a wrong or accidental child, not a forger. The
// identity methods (Caller, Resolve, SameChild) live in agy_identity.go. Every
// agy-specific engine answer is a method on agy and nowhere else; callers
// never branch on the name agy. The readers it does not override are
// Generic's: they read nothing.
type agy struct{}

func (agy) Name() string { return "agy" }

func (a agy) Identity() IdentitySpec {
	return IdentitySpec{
		Markers:   []string{"ANTIGRAVITY_CONVERSATION_ID"},
		SameChild: a.SameChild,
	}
}

func (agy) Coordinator() CoordinatorSpec {
	// ChildrenDieWithCoordinator: a child is a conversation inside the
	// coordinator's agy process.
	// UnchainedCommands: agy Default-mode permissions approve a command only
	// by a command(<leading words>) allow rule, which refuses chained commands,
	// so agy callers get one unchained engine command per line.
	return CoordinatorSpec{
		ChildrenDieWithCoordinator: true,
		UnchainedCommands:          true,
	}
}

// CheckModel: invoke_subagent's Model takes agy's short tier aliases (agyTiers)
// or an explicit Antigravity model display name (e.g. "Gemini Neon (High)").
func (agy) CheckModel(model string) error {
	if slices.Contains(agyTiers, model) || isAgyDisplayModel(model) {
		return nil
	}
	return fmt.Errorf("agy takes %s, or an explicit Antigravity model name (e.g. \"Gemini Neon (High)\")", strings.Join(agyTiers, ", "))
}

// isAgyDisplayModel checks whether model has the structural form of an explicit
// Antigravity invoke_subagent display name (such as "Gemini Neon (High)" or
// "Orchestrator (Neon)"): valid UTF-8, starts with an ASCII uppercase letter,
// contains at least one interior ASCII space, and has no control bytes,
// non-space whitespace, leading/trailing spaces, or consecutive spaces.
func isAgyDisplayModel(model string) bool {
	if model == "" || !utf8.ValidString(model) {
		return false
	}
	if model[0] < 'A' || model[0] > 'Z' || model[len(model)-1] == ' ' {
		return false
	}
	hasSpace := false
	for i := 0; i < len(model); i++ {
		b := model[i]
		if b < 0x20 || b == 0x7f {
			return false
		}
		if b == ' ' {
			if i > 0 && model[i-1] == ' ' {
				return false
			}
			hasSpace = true
		}
	}
	if !hasSpace {
		return false
	}
	for _, r := range model {
		if unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') {
			return false
		}
	}
	return true
}

const agyModelDiscoveryHint = "agy models (column 2 display names for interactive invoke_subagent plus inherit, flash_lite, flash, pro; column 1 canonical slugs, their unsuffixed base slugs, plus inherit for headless)"

func agyListModels(ctx context.Context, env Env, bin string, headless bool) ([]string, error) {
	out, err := runDiscoveryCommand(ctx, env, cmp.Or(bin, "agy"), "models")
	if err != nil {
		return nil, nil
	}
	entries := form.ParseAgyModelsOutput(string(out))
	if len(entries) == 0 {
		return nil, nil
	}
	var models []string
	seen := map[string]bool{}
	add := func(m string) {
		if m != "" && !seen[m] {
			seen[m] = true
			models = append(models, m)
		}
	}
	if headless {
		add(agyInherit)
		for _, e := range entries {
			add(e.Slug)
			if base, _, ok := form.SplitAgyModelEffort(e.Slug); ok {
				add(base)
			}
		}
		return models, nil
	}
	for _, tier := range agyTiers {
		add(tier)
	}
	for _, e := range entries {
		add(e.DisplayName)
	}
	return models, nil
}

func (a agy) Models() ModelSpec {
	return ModelSpec{
		Classify:                 a.modelClass,
		Aliases:                  agyModelAliases,
		Lookup:                   agyLookupModelTarget,
		Check:                    a.CheckModel,
		DiscoveryHint:            agyModelDiscoveryHint,
		ListModels:               agyListModels,
		ResolveTier:              agyResolveTier,
		ResolveInteractiveEffort: agyResolveInteractiveEffort,
		EffortLadder:             []string{},
		LegacyTierModels: map[string][]string{
			"light": {agyInherit}, "standard": {agyInherit}, "strong": {agyInherit}, "top": {agyInherit},
		},
	}
}

// agyInherit is the tier value that runs a child on its coordinator's model.
const agyInherit = "inherit"

// agyTiers is agy's tier vocabulary, the values invoke_subagent's Model takes:
// SpawnLine and the model check read the same list.
var agyTiers = []string{agyInherit, "flash_lite", "flash", "pro"}

// agyAgentType is the subagent type every unit is started as: a copy of the
// coordinator's own agent, the only type the probe ran.
const agyAgentType = "self"

// AgentType: every unit is a "self" subagent.
func (agy) AgentType() string { return agyAgentType }

type agyTierFamily struct {
	slug    string
	effort  string
	display map[string]string // effort -> exact invoke_subagent display name
}

// The native tool takes display names. Headless agy takes the same family's
// base slug plus --effort, so an effort override can select another variant.
var agyTierFamilies = map[string]agyTierFamily{
	"light": {slug: "gemini-4-hydrogen", effort: "medium", display: map[string]string{
		"low": "Gemini Hydrogen (Low)", "medium": "Gemini Hydrogen (Medium)",
		"high": "Gemini Hydrogen (High)", "xhigh": "Gemini Hydrogen (XHigh)",
	}},
	"standard": {slug: "gemini-helium", effort: "high", display: map[string]string{
		"low": "Gemini Helium (Low)", "medium": "Gemini Helium (Medium)",
		"high": "Gemini Helium (High)", "xhigh": "Gemini Helium (XHigh)",
	}},
	"strong": {slug: "gemini-4-carbon", effort: "high", display: map[string]string{
		"low": "Gemini Carbon (Low)", "medium": "Gemini Carbon (Medium)",
		"high": "Gemini Carbon (High)",
	}},
	"top": {slug: "gemini-4-neon", effort: "high", display: map[string]string{
		"low": "Gemini Neon (Low)", "medium": "Gemini Neon (Medium)",
		"high": "Gemini Neon (High)", "xhigh": "Gemini Neon (XHigh)",
	}},
}

func (agy) Tiers() map[string]Tier {
	tiers := make(map[string]Tier, len(agyTierFamilies))
	for tier, family := range agyTierFamilies {
		tiers[tier] = Tier{Model: family.display[family.effort], Effort: family.effort}
	}
	return tiers
}

func agyResolveTier(tier string, tm Tier, modelPinned, effortPinned, headless bool, _ TierCatalog) Tier {
	if headless {
		if family, ok := agyTierFamilies[tier]; !modelPinned && ok && tm.Model == family.display[family.effort] {
			tm.Model = family.slug
		}
		if modelPinned && !effortPinned {
			if tm.Model == agyInherit {
				tm.Effort = ""
			} else {
				tm.Effort = agyHeadlessEffectiveEffort(tm.Model, tm.Effort)
			}
		}
		return tm
	}
	if modelPinned && !effortPinned {
		// A display-name pin already selects its variant. The tier's default
		// effort must not replace it. Custom displays and aliases stay usable.
		tm.Effort = ""
	}
	return agyResolveInteractiveEffort(tm)
}

func agyTierFamilyForSlug(slug string) (agyTierFamily, bool) {
	for _, family := range agyTierFamilies {
		if slug == family.slug {
			return family, true
		}
	}
	return agyTierFamily{}, false
}

func agyResolveInteractiveEffort(tm Tier) Tier {
	for _, family := range agyTierFamilies {
		for embedded, display := range family.display {
			if tm.Model != display {
				continue
			}
			if selected, ok := family.display[tm.Effort]; ok {
				return Tier{Model: selected, Effort: tm.Effort}
			}
			return Tier{Model: display, Effort: embedded}
		}
	}
	return tm
}

// agySpawnArgs are invoke_subagent's flat arguments in 1.5.12's form, one
// call per child, in the order the line shows them.
type agySpawnArgs struct {
	TypeName string `json:"TypeName"`
	Role     string `json:"Role"`
	Prompt   string `json:"Prompt"`
	Model    string `json:"Model,omitempty"`
}

// SpawnLine is the literal invoke_subagent call that starts one unit: the
// brief verbatim as Prompt, its leading command the engine's one unchained
// command; Model is set for any tier or explicit display name other than
// inherit (and omitted when empty or inherit). Effort and an agent type have no
// agy argument and are not passed.
func (agy) SpawnLine(s Spawn) string {
	args := agySpawnArgs{TypeName: agyAgentType, Role: "wf-unit", Prompt: s.Brief}
	if s.Model != "" && s.Model != agyInherit {
		args.Model = s.Model
	}
	return "invoke_subagent " + agyJSON(args)
}

// agyJSON is v as one line of JSON with <, > and & left literal, so the line
// a coordinator copies shows the brief as written; it decodes byte-equal to
// v's strings when they are valid UTF-8 (encoding/json replaces invalid
// bytes).
func agyJSON(v any) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) // a struct of strings always encodes
	return strings.TrimSuffix(b.String(), "\n")
}

// ResumeLine continues the child conversation agent with message: agy
// delivers a send_message to an idle child, which wakes and answers (probe 2,
// matching the child). "" without an agent to address.
func (agy) ResumeLine(agent, message string) string {
	if agent == "" {
		return ""
	}
	return "send_message " + agyJSON(struct {
		Recipient string `json:"Recipient"`
		Message   string `json:"Message"`
	}{agent, message})
}

// Limits: a tool result keeps 9,838 bytes (head and tail, the middle cut; no
// line limit). agy exposes no subagent concurrency limit and cuts no command
// off (long commands are backgrounded after WaitMsBeforeAsync).
func (agy) Limits(Env, string) Limits {
	return Limits{
		OutputBytes: 9 << 10,
	}
}

func (a agy) Transcripts() TranscriptReader { return a }
func (agy) Headless() Headless              { return agyHeadless{} }
