package wf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

// httpGatewayClient connects short-lived workflow CLI commands or external-mode
// drivers to an out-of-process mcpgw.ControlServer (Mode B).
type httpGatewayClient struct {
	endpoint   string
	adminToken string
	httpClient *http.Client

	mu        sync.Mutex
	lastRunID string
}

var _ GatewayClient = (*httpGatewayClient)(nil)

func newHTTPGatewayClientFromFile(path string) (*httpGatewayClient, error) {
	cf, err := mcpgw.ReadControlFile(path)
	if err != nil {
		return nil, err
	}
	return newHTTPGatewayClient(cf)
}

func newHTTPGatewayClient(cf mcpgw.ControlFile) (*httpGatewayClient, error) {
	ep := strings.TrimSpace(cf.Endpoint)
	for len(ep) > 0 && ep[len(ep)-1] == '/' {
		ep = ep[:len(ep)-1]
	}
	if ep == "" {
		return nil, errors.New("wf: empty MCP gateway control endpoint")
	}
	if err := form.CheckLoopbackOrigin(ep); err != nil {
		return nil, fmt.Errorf("wf: invalid MCP gateway control endpoint: %w", err)
	}
	if err := form.CheckMCPGatewayToken(cf.AdminToken); err != nil {
		return nil, fmt.Errorf("wf: invalid MCP gateway admin token: %w", err)
	}
	return &httpGatewayClient{
		endpoint:   ep,
		adminToken: cf.AdminToken,
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}, nil
}

func (c *httpGatewayClient) resolveRunID(ctx context.Context, explicit string) string {
	if explicit != "" {
		return explicit
	}
	if fromCtx := gatewayRunIDFromContext(ctx); fromCtx != "" {
		return fromCtx
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastRunID
}

func (c *httpGatewayClient) doControlJSON(ctx context.Context, method, route string, reqBody any, respBody any) (int, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return 0, "", err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint+route, bodyReader)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Authorization", "Bearer "+c.adminToken)
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return resp.StatusCode, "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errEnv struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(rawResp, &errEnv) == nil && errEnv.Error != "" {
			return resp.StatusCode, errEnv.Error, nil
		}
		msg := strings.TrimSpace(string(rawResp))
		if msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		return resp.StatusCode, msg, nil
	}
	if respBody != nil && len(bytes.TrimSpace(rawResp)) > 0 {
		if err := json.Unmarshal(rawResp, respBody); err != nil {
			return resp.StatusCode, "", err
		}
	}
	return resp.StatusCode, "", nil
}

func (c *httpGatewayClient) OpenRun(ctx context.Context, ref mcpgw.RunRef) (string, error) {
	if ref.RunID == "" {
		return "", errors.New("wf: empty RunRef.RunID")
	}
	var out struct {
		RunID         string `json:"runId"`
		BindingDigest string `json:"bindingDigest"`
	}
	status, errMsg, err := c.doControlJSON(ctx, http.MethodPost, "/_control/v1/open-run", ref, &out)
	if err != nil {
		return "", err
	}
	switch status {
	case http.StatusOK:
		c.mu.Lock()
		c.lastRunID = ref.RunID
		c.mu.Unlock()
		return out.BindingDigest, nil
	case http.StatusConflict:
		return "", fmt.Errorf("%w: %w: %s", ErrGatewayBindingChanged, mcpgw.ErrRunBindingConflict, errMsg)
	case http.StatusUnauthorized:
		return "", fmt.Errorf("%w: %s", mcpgw.ErrUnauthorized, errMsg)
	default:
		return "", fmt.Errorf("mcpgw open-run HTTP %d: %s", status, errMsg)
	}
}

func (c *httpGatewayClient) CloseRun(ctx context.Context, runID string) error {
	if runID == "" {
		runID = c.resolveRunID(ctx, "")
	}
	if runID == "" {
		return nil
	}
	req := struct {
		RunID string `json:"runId"`
	}{RunID: runID}
	status, errMsg, err := c.doControlJSON(ctx, http.MethodPost, "/_control/v1/close-run", req, nil)
	if err != nil {
		return err
	}
	if status == http.StatusOK {
		c.mu.Lock()
		if c.lastRunID == runID {
			c.lastRunID = ""
		}
		c.mu.Unlock()
		return nil
	}
	if status == http.StatusUnauthorized {
		return fmt.Errorf("%w: %s", mcpgw.ErrUnauthorized, errMsg)
	}
	return fmt.Errorf("mcpgw close-run HTTP %d: %s", status, errMsg)
}

func (c *httpGatewayClient) PreviewCatalog(ctx context.Context, meta mcpgw.LaunchMeta, filter mcpgw.ToolFilter) (string, []string, error) {
	runID := c.resolveRunID(ctx, meta.RunID)
	if meta.RunID == "" {
		meta.RunID = runID
	}
	req := struct {
		RunID  string           `json:"runId"`
		Meta   mcpgw.LaunchMeta `json:"meta"`
		Filter mcpgw.ToolFilter `json:"filter"`
	}{
		RunID:  runID,
		Meta:   meta,
		Filter: filter,
	}
	var out struct {
		CatalogDigest string   `json:"catalogDigest"`
		Servers       []string `json:"servers"`
	}
	status, errMsg, err := c.doControlJSON(ctx, http.MethodPost, "/_control/v1/preview-catalog", req, &out)
	if err != nil {
		return "", nil, err
	}
	switch status {
	case http.StatusOK:
		return out.CatalogDigest, out.Servers, nil
	case http.StatusBadRequest:
		if strings.Contains(errMsg, mcpgw.ErrCatalogInvalid.Error()) {
			return "", nil, fmt.Errorf("%w: %s", mcpgw.ErrCatalogInvalid, errMsg)
		}
		return "", nil, fmt.Errorf("mcpgw preview-catalog HTTP 400: %s", errMsg)
	case http.StatusUnauthorized:
		return "", nil, fmt.Errorf("%w: %s", mcpgw.ErrUnauthorized, errMsg)
	default:
		return "", nil, fmt.Errorf("mcpgw preview-catalog HTTP %d: %s", status, errMsg)
	}
}

func (c *httpGatewayClient) RegisterLaunch(ctx context.Context, meta mcpgw.LaunchMeta, filter mcpgw.ToolFilter) (mcpgw.LaunchRegistration, error) {
	runID := c.resolveRunID(ctx, meta.RunID)
	if meta.RunID == "" {
		meta.RunID = runID
	}
	req := struct {
		RunID  string           `json:"runId"`
		Meta   mcpgw.LaunchMeta `json:"meta"`
		Filter mcpgw.ToolFilter `json:"filter"`
	}{
		RunID:  runID,
		Meta:   meta,
		Filter: filter,
	}
	var out mcpgw.LaunchRegistration
	status, errMsg, err := c.doControlJSON(ctx, http.MethodPost, "/_control/v1/register-launch", req, &out)
	if err != nil {
		return mcpgw.LaunchRegistration{}, err
	}
	switch status {
	case http.StatusOK:
		return out, nil
	case http.StatusBadRequest:
		if strings.Contains(errMsg, mcpgw.ErrCatalogInvalid.Error()) {
			return mcpgw.LaunchRegistration{}, fmt.Errorf("%w: %s", mcpgw.ErrCatalogInvalid, errMsg)
		}
		return mcpgw.LaunchRegistration{}, fmt.Errorf("mcpgw register-launch HTTP 400: %s", errMsg)
	case http.StatusUnauthorized:
		return mcpgw.LaunchRegistration{}, fmt.Errorf("%w: %s", mcpgw.ErrUnauthorized, errMsg)
	default:
		return mcpgw.LaunchRegistration{}, fmt.Errorf("mcpgw register-launch HTTP %d: %s", status, errMsg)
	}
}

func (c *httpGatewayClient) RevokeLaunch(ctx context.Context, launchID string, reason string) error {
	if launchID == "" {
		return errors.New("wf: empty launchID")
	}
	runID := c.resolveRunID(ctx, "")
	req := struct {
		RunID    string `json:"runId,omitempty"`
		LaunchID string `json:"launchId"`
		Reason   string `json:"reason,omitempty"`
	}{
		RunID:    runID,
		LaunchID: launchID,
		Reason:   reason,
	}
	status, errMsg, err := c.doControlJSON(ctx, http.MethodPost, "/_control/v1/revoke-launch", req, nil)
	if err != nil {
		return err
	}
	if status == http.StatusOK {
		return nil
	}
	if status == http.StatusUnauthorized {
		return fmt.Errorf("%w: %s", mcpgw.ErrUnauthorized, errMsg)
	}
	return fmt.Errorf("mcpgw revoke-launch HTTP %d: %s", status, errMsg)
}

func (c *httpGatewayClient) Healthy(ctx context.Context) (mcpgw.GatewayHealth, error) {
	route := "/_control/v1/health"
	if runID := gatewayRunIDFromContext(ctx); runID != "" {
		route += "?runId=" + url.QueryEscape(runID)
	}
	var out mcpgw.GatewayHealth
	status, errMsg, err := c.doControlJSON(ctx, http.MethodGet, route, nil, &out)
	if err != nil {
		return mcpgw.GatewayHealth{}, err
	}
	if status == http.StatusOK {
		return out, nil
	}
	if status == http.StatusUnauthorized {
		return mcpgw.GatewayHealth{}, fmt.Errorf("%w: %s", mcpgw.ErrUnauthorized, errMsg)
	}
	return mcpgw.GatewayHealth{}, fmt.Errorf("mcpgw health HTTP %d: %s", status, errMsg)
}

func (c *httpGatewayClient) Close(context.Context) error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	return nil
}
