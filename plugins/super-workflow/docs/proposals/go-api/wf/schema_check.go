package wf

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

// JSONSchemaCheck builds a named submission Check that validates a JSON
// payload extracted from a decoded output against schema. When extract is nil,
// out is marshaled with json.Marshal and validated against schema.
func JSONSchemaCheck[O any](name string, schema json.RawMessage, extract func(O) (json.RawMessage, error)) Check[O] {
	clonedSchema := bytes.Clone(schema)
	return Checkf[O](name, func(out O, _ Ctx) error {
		if len(bytes.TrimSpace(clonedSchema)) == 0 {
			return fmt.Errorf("empty JSON Schema in check %q", name)
		}
		var doc json.RawMessage
		if extract != nil {
			raw, err := extract(out)
			if err != nil {
				return err
			}
			doc = raw
		} else {
			raw, err := json.Marshal(out)
			if err != nil {
				return fmt.Errorf("marshal output for schema check: %w", err)
			}
			doc = raw
		}
		return form.ValidateJSONSchema(clonedSchema, doc)
	})
}

// ToolOutputSchemaCheck builds a submission Check named
// "tool-output-schema:<tool.Name>" that validates the JSON payload extracted
// from out against tool.OutputSchema (or rejects at submission if tool has no
// OutputSchema). When extract is nil, out is marshaled with json.Marshal.
func ToolOutputSchemaCheck[O any](tool mcpgw.Tool, extract func(O) (json.RawMessage, error)) Check[O] {
	checkName := "tool-output-schema"
	if tool.Name != "" {
		checkName = "tool-output-schema:" + tool.Name
	}
	return JSONSchemaCheck[O](checkName, tool.OutputSchema, extract)
}
