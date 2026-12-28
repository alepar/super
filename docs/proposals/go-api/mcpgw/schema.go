package mcpgw

import (
	"encoding/json"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

// ValidateJSONSchema validates doc against schema using the built-in zero-dependency
// MCP JSON Schema subset validator (type, properties, required, additionalProperties,
// items, enum, const, numeric/string/array bounds, pattern, allOf/anyOf/oneOf/not,
// and local JSON-Pointer $ref with cycle detection).
func ValidateJSONSchema(schema, doc json.RawMessage) error {
	return form.ValidateJSONSchema(schema, doc)
}

// WithValidateToolInputs enables or disables gateway-side validation of incoming
// tools/call arguments against Tool.InputSchema before invoking Resolver.Resolve.
// Invalid arguments record CallStatusDenied (UnavailableCause: "invalid-arguments")
// and return JSON-RPC -32602 Invalid params.
func WithValidateToolInputs(enabled bool) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.ValidateToolInputs = enabled
	}
}

// WithValidateToolOutputs enables or disables gateway-side validation of outgoing
// non-error Reply.StructuredContent against Tool.OutputSchema (when declared).
// Missing or non-conforming structured output is logged privately, masked on the
// wire, and recorded as CallStatusResolverError (UnavailableCause: "output-schema-mismatch").
func WithValidateToolOutputs(enabled bool) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.ValidateToolOutputs = enabled
	}
}

// WithSchemaValidator overrides the JSON Schema validator function used when
// WithValidateToolInputs or WithValidateToolOutputs is enabled (defaults to
// ValidateJSONSchema when fn is nil).
func WithSchemaValidator(fn func(schema, doc json.RawMessage) error) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.SchemaValidator = fn
	}
}
