package wf

import (
	"context"
	"encoding/json"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

// MCPGatewayControlVar names the environment variable pointing to an external
// gateway serve control file JSON path.
const MCPGatewayControlVar = "SUPER_WF_MCP_GATEWAY_CONTROL"

// MCPGatewayLaunchTokenVar names the per-launch environment variable carrying a
// child's bearer route credential in memory without persisting sibling tokens in
// shared state files on disk.
const MCPGatewayLaunchTokenVar = "SUPER_WF_MCP_GATEWAY_TOKEN"

// MCPGatewayReceiptsDirVar names the environment variable configuring an
// out-of-state private directory (<dir>/<runID>/receipts.jsonl) for gateway call
// receipts on read and owner commands.
const MCPGatewayReceiptsDirVar = "SUPER_WF_MCP_GATEWAY_RECEIPTS_DIR"

// DefaultMCPGatewayLaunchConfigPrefix is the default filename prefix for
// per-launch MCP configuration files (<prefix><launchID>.mcp.json).
const DefaultMCPGatewayLaunchConfigPrefix = "launch-"

// GatewayClient is the two-implementation seam (*inProcessGatewayClient and
// *httpGatewayClient) through which the engine manages run and launch routes on
// an attached mcpgw host.
type GatewayClient interface {
	OpenRun(ctx context.Context, ref mcpgw.RunRef) (bindingDigest string, err error)
	CloseRun(ctx context.Context, runID string) error
	PreviewCatalog(ctx context.Context, meta mcpgw.LaunchMeta, filter mcpgw.ToolFilter) (catalogDigest string, servers []string, err error)
	RegisterLaunch(ctx context.Context, meta mcpgw.LaunchMeta, filter mcpgw.ToolFilter) (mcpgw.LaunchRegistration, error)
	RevokeLaunch(ctx context.Context, launchID string, reason string) error
	Healthy(ctx context.Context) (mcpgw.GatewayHealth, error)
	Close(ctx context.Context) error
}

func isNullOrWhitespaceBinding(raw json.RawMessage) bool {
	start := 0
	for start < len(raw) && (raw[start] == ' ' || raw[start] == '\t' || raw[start] == '\n' || raw[start] == '\r') {
		start++
	}
	end := len(raw)
	for end > start && (raw[end-1] == ' ' || raw[end-1] == '\t' || raw[end-1] == '\n' || raw[end-1] == '\r') {
		end--
	}
	if start == end {
		return true
	}
	return end-start == 4 &&
		raw[start] == 'n' &&
		raw[start+1] == 'u' &&
		raw[start+2] == 'l' &&
		raw[start+3] == 'l'
}

// ComputeGatewayBindingDigest computes the canonical SHA-256 hex digest over
// {"protocolPolicyVersion": 1, "required": required, "binding": <canonical-json-or-null>}.
func ComputeGatewayBindingDigest(required bool, binding json.RawMessage) (string, error) {
	canonBinding := json.RawMessage("null")
	if !isNullOrWhitespaceBinding(binding) {
		canon, err := form.CanonicalJSON(binding)
		if err != nil {
			return "", err
		}
		canonBinding = json.RawMessage(canon)
	}
	envelope, err := json.Marshal(struct {
		Binding               json.RawMessage `json:"binding"`
		ProtocolPolicyVersion int             `json:"protocolPolicyVersion"`
		Required              bool            `json:"required"`
	}{
		Binding:               canonBinding,
		ProtocolPolicyVersion: 1,
		Required:              required,
	})
	if err != nil {
		return "", err
	}
	return form.CanonicalJSONDigest(envelope)
}
