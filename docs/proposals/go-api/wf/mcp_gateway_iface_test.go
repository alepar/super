package wf_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/wf"
)

func TestComputeGatewayBindingDigestAndErrors(t *testing.T) {
	if !errors.Is(wf.ErrGatewayBindingChanged, wf.ErrGatewayBindingChanged) {
		t.Fatal("ErrGatewayBindingChanged must match itself")
	}
	if !errors.Is(wf.ErrGatewayBindingChanged, wf.ErrRejected) {
		t.Fatal("ErrGatewayBindingChanged must wrap ErrRejected")
	}
	if wf.MCPGatewayControlVar != "SUPER_WF_MCP_GATEWAY_CONTROL" {
		t.Fatalf("MCPGatewayControlVar = %q", wf.MCPGatewayControlVar)
	}

	dNil, err := wf.ComputeGatewayBindingDigest(true, nil)
	if err != nil || len(dNil) != 64 {
		t.Fatalf("ComputeGatewayBindingDigest(nil) = (%q, %v)", dNil, err)
	}
	dNull, err := wf.ComputeGatewayBindingDigest(true, json.RawMessage(` null `))
	if err != nil || dNull != dNil {
		t.Fatalf("null binding digest %q != nil binding digest %q (err=%v)", dNull, dNil, err)
	}
	dOpt, err := wf.ComputeGatewayBindingDigest(false, nil)
	if err != nil || dOpt == dNil {
		t.Fatalf("required=false digest %q collided with required=true %q (err=%v)", dOpt, dNil, err)
	}

	d1, err := wf.ComputeGatewayBindingDigest(true, json.RawMessage(`{"b":1,"a":"x"}`))
	if err != nil {
		t.Fatal(err)
	}
	d2, err := wf.ComputeGatewayBindingDigest(true, json.RawMessage(`{ "a" : "x", "b" : 1 }`))
	if err != nil {
		t.Fatal(err)
	}
	if d1 != d2 {
		t.Fatalf("canonical binding digest mismatch: %q vs %q", d1, d2)
	}

	if _, err := wf.ComputeGatewayBindingDigest(true, json.RawMessage(`{bad`)); err == nil {
		t.Error("ComputeGatewayBindingDigest accepted invalid JSON")
	}
}

func TestGatewayContractTypesRoundTrip(t *testing.T) {
	var _ wf.GatewayClient

	cfg := wf.MCPGatewayRunConfig{
		Required:        true,
		Binding:         json.RawMessage(`{"env":"test"}`),
		ExplicitDisable: false,
		ToolTimeout:     3 * time.Minute,
		StartupTimeout:  20 * time.Second,
	}
	started := wf.RunStartedData{
		Def:     "demo",
		Version: 1,
		MCPGateway: &wf.MCPGatewayJournalConfig{
			Required:      cfg.Required,
			Binding:       cfg.Binding,
			BindingDigest: "deadbeef",
		},
		ParentLink: &mcpgw.RunLink{
			RunID:    "parent-run",
			LaunchID: "L1",
			CallID:   "C1",
			Server:   "gw",
			Tool:     "delegate",
		},
		Tags: map[string]string{"stage": "wave0"},
	}
	raw, err := json.Marshal(started)
	if err != nil {
		t.Fatal(err)
	}
	var decoded wf.RunStartedData
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.MCPGateway == nil || !decoded.MCPGateway.Required || string(decoded.MCPGateway.Binding) != `{"env":"test"}` || decoded.MCPGateway.BindingDigest != "deadbeef" {
		t.Fatalf("decoded MCPGateway = %+v", decoded.MCPGateway)
	}
	if decoded.ParentLink == nil || decoded.ParentLink.CallID != "C1" || decoded.Tags["stage"] != "wave0" {
		t.Fatalf("decoded linkage = %+v, tags=%+v", decoded.ParentLink, decoded.Tags)
	}

	lost := wf.AttemptLostData{
		Name:           "unit-1",
		Cause:          wf.LostCauseGatewayInventory,
		ChildUnstopped: true,
	}
	lostRaw, err := json.Marshal(lost)
	if err != nil {
		t.Fatal(err)
	}
	var lostBack wf.AttemptLostData
	if err := json.Unmarshal(lostRaw, &lostBack); err != nil {
		t.Fatal(err)
	}
	if !lostBack.ChildUnstopped || lostBack.Cause != wf.LostCauseGatewayInventory {
		t.Fatalf("decoded AttemptLostData = %+v", lostBack)
	}
}
