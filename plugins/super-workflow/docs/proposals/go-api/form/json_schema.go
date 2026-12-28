package form

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ErrInvalidJSONSchema indicates a malformed JSON Schema document or unsupported
// external/cyclic $ref encountered during ValidateJSONSchema.
var ErrInvalidJSONSchema = errors.New("invalid JSON schema")

// ErrJSONSchemaValidation indicates that a JSON value violated one or more JSON
// Schema constraints.
var ErrJSONSchemaValidation = errors.New("JSON schema validation failed")

type refVisitKey struct {
	ref     string
	docPath string
}

type schemaValidatorState struct {
	root       any
	activeRefs map[refVisitKey]bool
	regexCache map[string]*regexp.Regexp
	errs       []string
	schemaErr  error
}

func decodeSingleJSONNumberAware(raw json.RawMessage) (any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("empty JSON input")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("unexpected trailing JSON token")
		}
		return nil, err
	}
	return val, nil
}

// ValidateJSONSchema validates docRaw against schemaRaw using a zero-dependency
// validator covering the MCP JSON Schema subset: boolean schemas, type (scalar
// or array), properties, required, additionalProperties (boolean or subschema),
// items, enum, const, minimum, maximum, exclusiveMinimum, exclusiveMaximum,
// minLength, maxLength, minItems, maxItems, pattern, allOf, anyOf, oneOf, not,
// and local JSON-Pointer $ref (such as #/$defs/... or #/definitions/...) with
// cycle detection.
func ValidateJSONSchema(schemaRaw, docRaw json.RawMessage) error {
	rootSchema, err := decodeSingleJSONNumberAware(schemaRaw)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidJSONSchema, err)
	}
	switch rootSchema.(type) {
	case bool, map[string]any:
	default:
		return fmt.Errorf("%w: root schema must be a JSON object or boolean", ErrInvalidJSONSchema)
	}

	docVal, err := decodeSingleJSONNumberAware(docRaw)
	if err != nil {
		return fmt.Errorf("%w: invalid JSON document: %v", ErrJSONSchemaValidation, err)
	}

	st := &schemaValidatorState{
		root:       rootSchema,
		activeRefs: make(map[refVisitKey]bool),
		regexCache: make(map[string]*regexp.Regexp),
	}
	st.validateNode(rootSchema, docVal, "")
	if st.schemaErr != nil {
		return st.schemaErr
	}
	if len(st.errs) > 0 {
		return fmt.Errorf("%w: %s", ErrJSONSchemaValidation, strings.Join(st.errs, "; "))
	}
	return nil
}

func (st *schemaValidatorState) failSchema(path, format string, args ...any) {
	if st.schemaErr != nil {
		return
	}
	loc := path
	if loc == "" {
		loc = "(root)"
	}
	st.schemaErr = fmt.Errorf("%w at %s: %s", ErrInvalidJSONSchema, loc, fmt.Sprintf(format, args...))
}

func (st *schemaValidatorState) addErr(path, format string, args ...any) {
	loc := path
	if loc == "" {
		loc = "(root)"
	}
	st.errs = append(st.errs, loc+": "+fmt.Sprintf(format, args...))
}

func (st *schemaValidatorState) evalSubschema(sub any, val any, path string) (ok bool, errs []string) {
	child := &schemaValidatorState{
		root:       st.root,
		activeRefs: maps.Clone(st.activeRefs),
		regexCache: st.regexCache,
	}
	child.validateNode(sub, val, path)
	if child.schemaErr != nil {
		if st.schemaErr == nil {
			st.schemaErr = child.schemaErr
		}
		return false, nil
	}
	return len(child.errs) == 0, child.errs
}

func (st *schemaValidatorState) resolveLocalRef(ref string, path string) (any, bool) {
	if ref == "" || ref[0] != '#' {
		st.failSchema(path, "unsupported non-local $ref %q (only local '#' JSON pointers are supported)", ref)
		return nil, false
	}
	if ref == "#" {
		return st.root, true
	}
	ptr, hasSlash := strings.CutPrefix(ref, "#/")
	if !hasSlash {
		st.failSchema(path, "invalid $ref pointer %q", ref)
		return nil, false
	}
	cur := st.root
	for _, rawSeg := range strings.Split(ptr, "/") {
		seg := unescapeJSONPointerToken(rawSeg)
		switch node := cur.(type) {
		case map[string]any:
			next, exists := node[seg]
			if !exists {
				st.failSchema(path, "unresolved $ref %q at segment %q", ref, seg)
				return nil, false
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				st.failSchema(path, "unresolved $ref %q at array index %q", ref, seg)
				return nil, false
			}
			cur = node[idx]
		default:
			st.failSchema(path, "unresolved $ref %q into non-container", ref)
			return nil, false
		}
	}
	return cur, true
}

func unescapeJSONPointerToken(tok string) string {
	if !strings.Contains(tok, "~") {
		return tok
	}
	tok = strings.ReplaceAll(tok, "~1", "/")
	tok = strings.ReplaceAll(tok, "~0", "~")
	return tok
}

func escapeJSONPointerToken(tok string) string {
	if !strings.ContainsAny(tok, "~/") {
		return tok
	}
	tok = strings.ReplaceAll(tok, "~", "~0")
	tok = strings.ReplaceAll(tok, "/", "~1")
	return tok
}

func (st *schemaValidatorState) validateNode(schemaNode any, val any, path string) {
	if st.schemaErr != nil {
		return
	}
	switch sc := schemaNode.(type) {
	case bool:
		if !sc {
			st.addErr(path, "rejected by false schema")
		}
		return
	case map[string]any:
		st.validateObjectSchema(sc, val, path)
	default:
		st.failSchema(path, "schema node must be a JSON object or boolean, got %s", schemaJSONTypeName(schemaNode))
	}
}

func (st *schemaValidatorState) validateObjectSchema(sc map[string]any, val any, path string) {
	if rawRef, hasRef := sc["$ref"]; hasRef {
		refStr, ok := rawRef.(string)
		if !ok {
			st.failSchema(path, "$ref must be a string")
			return
		}
		visitKey := refVisitKey{ref: refStr, docPath: path}
		if st.activeRefs[visitKey] {
			st.failSchema(path, "cyclic $ref %q", refStr)
			return
		}
		target, ok := st.resolveLocalRef(refStr, path)
		if !ok {
			return
		}
		st.activeRefs[visitKey] = true
		st.validateNode(target, val, path)
		delete(st.activeRefs, visitKey)
		if st.schemaErr != nil {
			return
		}
	}

	if rawType, hasType := sc["type"]; hasType {
		wantTypes, ok := parseSchemaTypes(rawType)
		if !ok {
			st.failSchema(path, "invalid \"type\" keyword")
			return
		}
		if !matchesAnyJSONSchemaType(wantTypes, val) {
			st.addErr(path, "want type %s, got %s", strings.Join(wantTypes, "|"), schemaJSONTypeName(val))
		}
	}

	if constVal, hasConst := sc["const"]; hasConst {
		if !jsonValuesEqual(constVal, val) {
			st.addErr(path, "value does not match const")
		}
	}

	if rawEnum, hasEnum := sc["enum"]; hasEnum {
		enumList, ok := rawEnum.([]any)
		if !ok {
			st.failSchema(path, "\"enum\" must be an array")
			return
		}
		matched := false
		for _, cand := range enumList {
			if jsonValuesEqual(cand, val) {
				matched = true
				break
			}
		}
		if !matched {
			st.addErr(path, "value is not one of the allowed enum values")
		}
	}

	if rawAllOf, hasAllOf := sc["allOf"]; hasAllOf {
		list, ok := rawAllOf.([]any)
		if !ok {
			st.failSchema(path, "\"allOf\" must be an array")
			return
		}
		for _, sub := range list {
			st.validateNode(sub, val, path)
			if st.schemaErr != nil {
				return
			}
		}
	}

	if rawAnyOf, hasAnyOf := sc["anyOf"]; hasAnyOf {
		list, ok := rawAnyOf.([]any)
		if !ok || len(list) == 0 {
			st.failSchema(path, "\"anyOf\" must be a non-empty array")
			return
		}
		anyOK := false
		for _, sub := range list {
			okSub, _ := st.evalSubschema(sub, val, path)
			if st.schemaErr != nil {
				return
			}
			if okSub {
				anyOK = true
				break
			}
		}
		if !anyOK {
			st.addErr(path, "value does not match any subschema in anyOf")
		}
	}

	if rawOneOf, hasOneOf := sc["oneOf"]; hasOneOf {
		list, ok := rawOneOf.([]any)
		if !ok || len(list) == 0 {
			st.failSchema(path, "\"oneOf\" must be a non-empty array")
			return
		}
		matches := 0
		for _, sub := range list {
			okSub, _ := st.evalSubschema(sub, val, path)
			if st.schemaErr != nil {
				return
			}
			if okSub {
				matches++
			}
		}
		if matches != 1 {
			st.addErr(path, "value matched %d subschemas in oneOf, want 1", matches)
		}
	}

	if rawNot, hasNot := sc["not"]; hasNot {
		okSub, _ := st.evalSubschema(rawNot, val, path)
		if st.schemaErr != nil {
			return
		}
		if okSub {
			st.addErr(path, "value matched excluded \"not\" schema")
		}
	}

	switch typed := val.(type) {
	case string:
		st.validateStringKeywords(sc, typed, path)
	case json.Number:
		st.validateNumberKeywords(sc, typed, path)
	case []any:
		st.validateArrayKeywords(sc, typed, path)
	case map[string]any:
		st.validateObjectKeywords(sc, typed, path)
	}
}

func (st *schemaValidatorState) validateStringKeywords(sc map[string]any, s string, path string) {
	runeLen := utf8.RuneCountInString(s)
	if rawMin, ok := sc["minLength"]; ok {
		minLen, valid := parseSchemaNonNegInt(rawMin)
		if !valid {
			st.failSchema(path, "\"minLength\" must be a non-negative integer")
			return
		}
		if runeLen < minLen {
			st.addErr(path, "string length %d < minLength %d", runeLen, minLen)
		}
	}
	if rawMax, ok := sc["maxLength"]; ok {
		maxLen, valid := parseSchemaNonNegInt(rawMax)
		if !valid {
			st.failSchema(path, "\"maxLength\" must be a non-negative integer")
			return
		}
		if runeLen > maxLen {
			st.addErr(path, "string length %d > maxLength %d", runeLen, maxLen)
		}
	}
	if rawPat, ok := sc["pattern"]; ok {
		pat, valid := rawPat.(string)
		if !valid {
			st.failSchema(path, "\"pattern\" must be a string")
			return
		}
		re, cached := st.regexCache[pat]
		if !cached {
			var err error
			re, err = regexp.Compile(pat)
			if err != nil {
				st.failSchema(path, "invalid \"pattern\" regexp %q: %v", pat, err)
				return
			}
			st.regexCache[pat] = re
		}
		if !re.MatchString(s) {
			st.addErr(path, "string does not match pattern %q", pat)
		}
	}
}

func (st *schemaValidatorState) validateNumberKeywords(sc map[string]any, num json.Number, path string) {
	valRat, ok := parseJSONNumberRat(num)
	if !ok {
		st.addErr(path, "invalid JSON number %q", num.String())
		return
	}

	exMinBool := false
	if rawExMin, hasExMin := sc["exclusiveMinimum"]; hasExMin {
		switch ex := rawExMin.(type) {
		case bool:
			exMinBool = ex
		case json.Number:
			bound, valid := parseJSONNumberRat(ex)
			if !valid {
				st.failSchema(path, "invalid \"exclusiveMinimum\" number")
				return
			}
			if valRat.Cmp(bound) <= 0 {
				st.addErr(path, "number %s <= exclusiveMinimum %s", num.String(), ex.String())
			}
		default:
			st.failSchema(path, "\"exclusiveMinimum\" must be a number or boolean")
			return
		}
	}

	if rawMin, hasMin := sc["minimum"]; hasMin {
		minNum, valid := rawMin.(json.Number)
		if !valid {
			st.failSchema(path, "\"minimum\" must be a number")
			return
		}
		bound, valid := parseJSONNumberRat(minNum)
		if !valid {
			st.failSchema(path, "invalid \"minimum\" number")
			return
		}
		cmp := valRat.Cmp(bound)
		if exMinBool {
			if cmp <= 0 {
				st.addErr(path, "number %s <= exclusive minimum %s", num.String(), minNum.String())
			}
		} else if cmp < 0 {
			st.addErr(path, "number %s < minimum %s", num.String(), minNum.String())
		}
	}

	exMaxBool := false
	if rawExMax, hasExMax := sc["exclusiveMaximum"]; hasExMax {
		switch ex := rawExMax.(type) {
		case bool:
			exMaxBool = ex
		case json.Number:
			bound, valid := parseJSONNumberRat(ex)
			if !valid {
				st.failSchema(path, "invalid \"exclusiveMaximum\" number")
				return
			}
			if valRat.Cmp(bound) >= 0 {
				st.addErr(path, "number %s >= exclusiveMaximum %s", num.String(), ex.String())
			}
		default:
			st.failSchema(path, "\"exclusiveMaximum\" must be a number or boolean")
			return
		}
	}

	if rawMax, hasMax := sc["maximum"]; hasMax {
		maxNum, valid := rawMax.(json.Number)
		if !valid {
			st.failSchema(path, "\"maximum\" must be a number")
			return
		}
		bound, valid := parseJSONNumberRat(maxNum)
		if !valid {
			st.failSchema(path, "invalid \"maximum\" number")
			return
		}
		cmp := valRat.Cmp(bound)
		if exMaxBool {
			if cmp >= 0 {
				st.addErr(path, "number %s >= exclusive maximum %s", num.String(), maxNum.String())
			}
		} else if cmp > 0 {
			st.addErr(path, "number %s > maximum %s", num.String(), maxNum.String())
		}
	}
}

func (st *schemaValidatorState) validateArrayKeywords(sc map[string]any, arr []any, path string) {
	if rawMin, ok := sc["minItems"]; ok {
		minItems, valid := parseSchemaNonNegInt(rawMin)
		if !valid {
			st.failSchema(path, "\"minItems\" must be a non-negative integer")
			return
		}
		if len(arr) < minItems {
			st.addErr(path, "array length %d < minItems %d", len(arr), minItems)
		}
	}
	if rawMax, ok := sc["maxItems"]; ok {
		maxItems, valid := parseSchemaNonNegInt(rawMax)
		if !valid {
			st.failSchema(path, "\"maxItems\" must be a non-negative integer")
			return
		}
		if len(arr) > maxItems {
			st.addErr(path, "array length %d > maxItems %d", len(arr), maxItems)
		}
	}
	if rawItems, ok := sc["items"]; ok {
		switch itemsSchema := rawItems.(type) {
		case bool, map[string]any:
			for i, elem := range arr {
				st.validateNode(itemsSchema, elem, path+"/"+strconv.Itoa(i))
				if st.schemaErr != nil {
					return
				}
			}
		case []any:
			for i := 0; i < len(arr) && i < len(itemsSchema); i++ {
				st.validateNode(itemsSchema[i], arr[i], path+"/"+strconv.Itoa(i))
				if st.schemaErr != nil {
					return
				}
			}
		default:
			st.failSchema(path, "\"items\" must be a schema object, boolean, or array")
		}
	}
}

func (st *schemaValidatorState) validateObjectKeywords(sc map[string]any, obj map[string]any, path string) {
	if rawReq, ok := sc["required"]; ok {
		reqList, valid := rawReq.([]any)
		if !valid {
			st.failSchema(path, "\"required\" must be an array of strings")
			return
		}
		for _, item := range reqList {
			name, isStr := item.(string)
			if !isStr {
				st.failSchema(path, "\"required\" elements must be strings")
				return
			}
			if _, present := obj[name]; !present {
				st.addErr(path, "missing required property %q", name)
			}
		}
	}

	var props map[string]any
	if rawProps, ok := sc["properties"]; ok {
		var valid bool
		props, valid = rawProps.(map[string]any)
		if !valid {
			st.failSchema(path, "\"properties\" must be an object")
			return
		}
		for _, name := range slices.Sorted(maps.Keys(props)) {
			if childVal, present := obj[name]; present {
				st.validateNode(props[name], childVal, path+"/"+escapeJSONPointerToken(name))
				if st.schemaErr != nil {
					return
				}
			}
		}
	}

	if rawAddl, ok := sc["additionalProperties"]; ok {
		switch addl := rawAddl.(type) {
		case bool:
			if !addl {
				for _, k := range slices.Sorted(maps.Keys(obj)) {
					if _, declared := props[k]; !declared {
						st.addErr(path, "additional property %q is not allowed", k)
					}
				}
			}
		case map[string]any:
			for _, k := range slices.Sorted(maps.Keys(obj)) {
				if _, declared := props[k]; !declared {
					st.validateNode(addl, obj[k], path+"/"+escapeJSONPointerToken(k))
					if st.schemaErr != nil {
						return
					}
				}
			}
		default:
			st.failSchema(path, "\"additionalProperties\" must be a boolean or schema object")
		}
	}
}

func parseSchemaTypes(raw any) ([]string, bool) {
	switch t := raw.(type) {
	case string:
		if !isValidJSONSchemaTypeName(t) {
			return nil, false
		}
		return []string{t}, true
	case []any:
		if len(t) == 0 {
			return nil, false
		}
		out := make([]string, 0, len(t))
		for _, elem := range t {
			s, ok := elem.(string)
			if !ok || !isValidJSONSchemaTypeName(s) {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	default:
		return nil, false
	}
}

func isValidJSONSchemaTypeName(s string) bool {
	switch s {
	case "null", "boolean", "object", "array", "number", "integer", "string":
		return true
	default:
		return false
	}
}

func matchesAnyJSONSchemaType(want []string, val any) bool {
	for _, w := range want {
		switch w {
		case "null":
			if val == nil {
				return true
			}
		case "boolean":
			if _, ok := val.(bool); ok {
				return true
			}
		case "string":
			if _, ok := val.(string); ok {
				return true
			}
		case "array":
			if _, ok := val.([]any); ok {
				return true
			}
		case "object":
			if _, ok := val.(map[string]any); ok {
				return true
			}
		case "number":
			if n, ok := val.(json.Number); ok {
				if _, valid := parseJSONNumberRat(n); valid {
					return true
				}
			}
		case "integer":
			if n, ok := val.(json.Number); ok {
				if rat, valid := parseJSONNumberRat(n); valid && rat.IsInt() {
					return true
				}
			}
		}
	}
	return false
}

func schemaJSONTypeName(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case json.Number:
		rat, ok := parseJSONNumberRat(x)
		if !ok {
			return "invalid number"
		}
		if rat.IsInt() {
			return "integer"
		}
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	default:
		return fmt.Sprintf("%T", v)
	}
}

const maxJSONNumberAbsExponent = 10000

func parseJSONNumberRat(n json.Number) (*big.Rat, bool) {
	s := n.String()
	if s == "" {
		return nil, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' || s[i] == 'E' {
			expStr := s[i+1:]
			if len(expStr) == 0 {
				return nil, false
			}
			if expStr[0] == '+' || expStr[0] == '-' {
				expStr = expStr[1:]
			}
			if len(expStr) == 0 {
				return nil, false
			}
			exp := 0
			for j := 0; j < len(expStr); j++ {
				c := expStr[j]
				if c < '0' || c > '9' {
					return nil, false
				}
				exp = exp*10 + int(c-'0')
				if exp > maxJSONNumberAbsExponent {
					return nil, false
				}
			}
			break
		}
	}
	r, ok := new(big.Rat).SetString(s)
	return r, ok
}

func parseSchemaNonNegInt(raw any) (int, bool) {
	n, ok := raw.(json.Number)
	if !ok {
		return 0, false
	}
	rat, valid := parseJSONNumberRat(n)
	if !valid || !rat.IsInt() || rat.Sign() < 0 {
		return 0, false
	}
	num := rat.Num()
	if !num.IsInt64() {
		return 0, false
	}
	v := num.Int64()
	if v > int64(^uint(0)>>1) {
		return 0, false
	}
	return int(v), true
}

func jsonValuesEqual(a, b any) bool {
	switch xa := a.(type) {
	case nil:
		return b == nil
	case bool:
		xb, ok := b.(bool)
		return ok && xa == xb
	case string:
		xb, ok := b.(string)
		return ok && xa == xb
	case json.Number:
		xb, ok := b.(json.Number)
		if !ok {
			return false
		}
		ra, okA := parseJSONNumberRat(xa)
		rb, okB := parseJSONNumberRat(xb)
		return okA && okB && ra.Cmp(rb) == 0
	case []any:
		xb, ok := b.([]any)
		if !ok || len(xa) != len(xb) {
			return false
		}
		for i := range xa {
			if !jsonValuesEqual(xa[i], xb[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		xb, ok := b.(map[string]any)
		if !ok || len(xa) != len(xb) {
			return false
		}
		for k, va := range xa {
			vb, exists := xb[k]
			if !exists || !jsonValuesEqual(va, vb) {
				return false
			}
		}
		return true
	default:
		return false
	}
}
