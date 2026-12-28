package wf_test

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/wf"
)

type schemaCheckState struct{}
type schemaDoneState struct{}
type schemaFailState struct{}

type schemaSubmission struct {
	Verdict string          `json:"verdict"`
	Payload json.RawMessage `json:"payload"`
}

func TestJSONSchemaCheckAndToolOutputSchemaCheck(t *testing.T) {
	tool := mcpgw.Tool{
		Name:        "structured_report",
		InputSchema: json.RawMessage(`{"type":"object"}`),
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"required": ["score", "items"],
			"additionalProperties": false,
			"properties": {
				"score": {"type": "integer", "minimum": 1, "maximum": 10},
				"items": {
					"type": "array",
					"minItems": 1,
					"items": {"type": "string", "minLength": 2}
				}
			}
		}`),
	}
	envelopeSchema := json.RawMessage(`{
		"type": "object",
		"required": ["verdict", "payload"],
		"properties": {
			"verdict": {"enum": ["pass", "fail"]},
			"payload": {"type": "object"}
		}
	}`)

	d := wf.New("schema-check-demo")
	ag := wf.NewAgent[schemaCheckState, schemaSubmission](d)
	done := wf.NewTerminal[schemaDoneState](d, wf.Success)
	fail := wf.NewTerminal[schemaFailState](d, wf.Stopped)
	d.OnFailure(wf.Blocked, fail)

	toDone := ag.To(done, "done")
	ag.Spec(
		wf.PromptText("produce structured report"),
		wf.Retry[schemaCheckState](wf.Const(2), ag.To(fail, "exhausted")),
		wf.JSONSchemaCheck[schemaSubmission]("envelope-schema", envelopeSchema, nil),
		wf.ToolOutputSchemaCheck[schemaSubmission](tool, func(out schemaSubmission) (json.RawMessage, error) {
			return out.Payload, nil
		}),
	)
	ag.Route(func(schemaSubmission, wf.Ctx) wf.Edge[schemaCheckState] { return toDone }, toDone)

	stateDir := filepath.Join(t.TempDir(), "state")
	wsDir := t.TempDir()
	eng := wf.NewEngine(wf.FileJournal(stateDir), wf.NewAdapters(), wf.EngineOptions{
		Defs:      []*wf.Def{d},
		Workspace: wsDir,
		StateRoot: stateDir,
		Harness:   "claude",
	}).(*wf.Engine)

	runID, err := eng.Run(d, nil, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	ins, err := eng.HandOut(runID, 1)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOut = (%+v, %v)", ins, err)
	}
	unit := ins[0].Name
	if _, err := eng.PromptClaim(runID, unit, ins[0].Claim); err != nil {
		t.Fatalf("PromptClaim: %v", err)
	}

	// 1. Validate rejects invalid enum on envelope-schema without recording anything.
	valRes, err := eng.Validate(runID, unit, wf.Submission{
		Output: json.RawMessage(`{"verdict":"maybe","payload":{"score":5,"items":["ok"]}}`),
	})
	if err != nil {
		t.Fatalf("Validate(bad verdict): %v", err)
	}
	if valRes.Class != wf.Refused || !strings.Contains(strings.Join(valRes.Refusal, "; "), "envelope-schema") {
		t.Fatalf("Validate(bad verdict) = %+v, want Refused naming envelope-schema", valRes)
	}

	// 2. Done with payload violating tool.OutputSchema refuses while keeping attempt open (or spending retry cleanly)
	// and names tool-output-schema:structured_report.
	badPayloadRes, err := eng.Done(runID, unit, wf.Submission{
		Output: json.RawMessage(`{"verdict":"pass","payload":{"score":0,"items":["ok"],"extra":true}}`),
	})
	if err != nil {
		t.Fatalf("Done(bad payload): %v", err)
	}
	if badPayloadRes.Class != wf.Refused || !strings.Contains(strings.Join(badPayloadRes.Refusal, "; "), "tool-output-schema:structured_report") {
		t.Fatalf("Done(bad payload) = %+v, want Refused naming tool-output-schema:structured_report", badPayloadRes)
	}

	// Re-handout if attempt was spent, otherwise reuse open unit.
	if !badPayloadRes.AttemptOpen {
		ins2, err := eng.HandOut(runID, 1)
		if err != nil || len(ins2) != 1 {
			t.Fatalf("HandOut retry = (%+v, %v)", ins2, err)
		}
		unit = ins2[0].Name
		if _, err := eng.PromptClaim(runID, unit, ins2[0].Claim); err != nil {
			t.Fatalf("PromptClaim retry: %v", err)
		}
	}

	// 3. Valid output satisfying both JSONSchemaCheck and ToolOutputSchemaCheck settles to Success.
	okRes, err := eng.Done(runID, unit, wf.Submission{
		Output: json.RawMessage(`{"verdict":"pass","payload":{"score":9,"items":["alpha","beta"]}}`),
	})
	if err != nil || okRes.Class != wf.Accepted {
		t.Fatalf("Done(valid) = (%+v, %v), want Accepted", okRes, err)
	}
	st, err := eng.Status(runID)
	if err != nil || st.Outcome != wf.Success {
		t.Fatalf("Status = (%+v, %v), want Success", st, err)
	}
}
