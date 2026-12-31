// Package raw provides a module-internal bridge between package wf and package
// wftest for test-only asset and prompt constructors (following
// google/safehtml/internal/raw and google/go-safeweb/safesql/internal/raw).
//
// Because this package lives under internal/, Go's build rules prevent any
// external module from importing it. Production workflow binaries therefore
// only supply assets via (*wf.Def).Assets with embed.FS and inline prompts via
// compile-time string constants, while wftest exposes test-only constructors
// without polluting wf's public API.
package raw

// WithAssets is assigned by wf.init() to attach an in-memory fs.FS AssetSet
// to a *wf.Def inside wftest.
var WithAssets any

// PromptText is assigned by wf.init() to construct a dynamic inline wf.Prompt
// from a runtime string inside wftest.
var PromptText any
