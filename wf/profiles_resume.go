package wf

import (
	"cmp"

	"github.com/alepar/super/form"
)

func (c *cli) takeResumeBoundaryModelMap(verb, stateDir string, run RunID, f *flags) int {
	if f.profile == "" && f.profileFile == "" {
		return c.takeBoundaryModelMap(verb, f)
	}
	if f.profile == "" && f.profileFile != "" {
		return c.failf(exitUsage, "%s: --profile-file requires --profile <name>", verb)
	}
	if f.profile == form.ProfileNone {
		return c.failf(exitUsage, "%s: --profile none is not valid on %s; omit --profile to keep the run's current model map", verb, verb)
	}
	if err := form.CheckProfileName(f.profile); err != nil {
		return c.failf(exitUsage, "%s: --profile: %v", verb, err)
	}
	j := c.budgeted(rootedFileJournal(stateDir, ""))
	unlock, err := j.Lock(run)
	if err != nil {
		return c.fromError(verb, err)
	}
	recs, err := j.Records(run)
	unlock()
	if err != nil {
		return c.fromError(verb, err)
	}
	var defName, startedWS string
	if len(recs) > 0 {
		data, derr := decodeData(recs[0])
		if derr != nil {
			return c.fromError(verb, derr)
		}
		if started, ok := data.(*RunStartedData); ok && started != nil {
			defName = started.Def
			startedWS = started.Workspace
		}
	}
	ws := cmp.Or(f.workspace, startedWS, ".")
	absWS, err := realPath(ws)
	if err != nil {
		return c.failf(exitInfra, "%s: %v", verb, err)
	}
	resolved, err := ResolveProfile(f.profile, defName, c.profileLookupOptions(f.profileFile, absWS))
	if err != nil {
		return c.failf(exitUsage, "%s: %v", verb, err)
	}
	if reg := c.registration(defName); reg != nil {
		if err := validateResolvedProfileOptions(reg.Def, resolved); err != nil {
			return c.failf(exitUsage, "%s: %v", verb, err)
		}
		if err := validateResolvedProfileRouting(reg.Def, resolved); err != nil {
			return c.failf(exitUsage, "%s: %v", verb, err)
		}
	}
	cliMap, cliRules, err := ParseModelMapSpec(f.modelMap...)
	if err != nil {
		return c.failf(exitUsage, "%s: %v", verb, err)
	}
	if resolved != nil {
		c.boundaryModelMap, c.boundaryLabelRules = mergeModelMapLayers(cliMap, cliRules, resolved.ModelMap, resolved.LabelRules)
		if c.boundaryModelMap == nil && len(c.boundaryLabelRules) == 0 {
			c.boundaryModelMap = map[string]string{}
		}
	} else {
		c.boundaryModelMap, c.boundaryLabelRules = cliMap, cliRules
	}
	return exitOK
}
