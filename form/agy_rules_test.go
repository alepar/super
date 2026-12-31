package form_test

import (
	"errors"
	"testing"

	"github.com/alepar/super/form"
)

func TestParseAgyPermissionRule(t *testing.T) {
	valid := []struct {
		raw    string
		kind   form.AgyRuleKind
		arg    string
		server string
		tool   string
	}{
		{"command(/bin/wf)", form.AgyRuleCommand, "/bin/wf", "", ""},
		{"command(git status)", form.AgyRuleCommand, "git status", "", ""},
		{"read_file(/repo/**)", form.AgyRuleReadFile, "/repo/**", "", ""},
		{"write_file(/state/**)", form.AgyRuleWriteFile, "/state/**", "", ""},
		{"edit_file(/repo/app/(auth)/page.tsx)", form.AgyRuleEditFile, "/repo/app/(auth)/page.tsx", "", ""},
		{"mcp(ext/*)", form.AgyRuleMCP, "ext/*", "ext", "*"},
		{"mcp(herdr-threads/thread_list)", form.AgyRuleMCP, "herdr-threads/thread_list", "herdr-threads", "thread_list"},
		{"mcp(*/*)", form.AgyRuleMCP, "*/*", "*", "*"},
		{"mcp__alpha__ping", form.AgyRuleMCP, "alpha/ping", "alpha", "ping"},
		{"mcp__alpha__*", form.AgyRuleMCP, "alpha/*", "alpha", "*"},
		{"WebSearch", form.AgyRuleTool, "WebSearch", "", ""},
		{"run_command", form.AgyRuleTool, "run_command", "", ""},
		{"*", form.AgyRuleTool, "*", "", ""},
	}
	for _, tc := range valid {
		r, err := form.ParseAgyPermissionRule(tc.raw)
		if err != nil {
			t.Errorf("ParseAgyPermissionRule(%q) unexpected error: %v", tc.raw, err)
			continue
		}
		if r.Raw != tc.raw || r.Kind != tc.kind || r.Arg != tc.arg || r.Server != tc.server || r.Tool != tc.tool {
			t.Errorf("ParseAgyPermissionRule(%q) = %+v, want kind=%q arg=%q srv=%q tool=%q",
				tc.raw, r, tc.kind, tc.arg, tc.server, tc.tool)
		}
		of, err := form.Parse[form.AgyPermissionRule](tc.raw)
		if err != nil || of.String() != tc.raw {
			t.Errorf("form.Parse[AgyPermissionRule](%q) = %q, %v", tc.raw, of, err)
		}
	}

	invalid := []string{
		"",
		" command(/bin/wf)",
		"command(/bin/wf) ",
		"--allow",
		"-p",
		"command()",
		"command(   )",
		"read_file()",
		"read_file( /repo/**)",
		"write_file(/state/** )",
		"edit_file()",
		"mcp()",
		"mcp(ext)",
		"mcp(/tool)",
		"mcp(ext/)",
		"mcp(ext/a/b)",
		"mcp(-ext/tool)",
		"mcp(ext /tool)",
		"unknown(foo)",
		"(foo)",
		"foo)",
		"foo(bar",
		"two words",
		"Read,Grep",
		"command(echo\nrm)",
		"WebSearch\x00",
	}
	for _, raw := range invalid {
		if r, err := form.ParseAgyPermissionRule(raw); err == nil {
			t.Errorf("ParseAgyPermissionRule(%q) accepted as %+v, want error", raw, r)
		} else if !errors.Is(err, form.ErrNotAgyPermissionRule) {
			t.Errorf("ParseAgyPermissionRule(%q) error = %v, want ErrNotAgyPermissionRule", raw, err)
		}
	}
}

func TestMatchAgyPermissionRuleCommandAndChainingRejection(t *testing.T) {
	wfRule, err := form.ParseAgyPermissionRule("command(/bin/wf)")
	if err != nil {
		t.Fatal(err)
	}
	gitStatusRule, err := form.ParseAgyPermissionRule("command(git status)")
	if err != nil {
		t.Fatal(err)
	}

	allowed := []struct {
		rule form.AgyPermissionRule
		cmd  string
	}{
		{wfRule, "/bin/wf"},
		{wfRule, "/bin/wf done r1 u#1 --state-dir /state"},
		{wfRule, "'/bin/wf' failed 'r1' 'u#1' --reason 'assertion failed: a; b | c'"},
		{wfRule, `"/bin/wf" prompt r1 --claim abc`},
		{gitStatusRule, "git status"},
		{gitStatusRule, "git status --short --branch"},
	}
	for _, tc := range allowed {
		if !form.MatchAgyPermissionRule(tc.rule, form.AgyToolTarget{ToolName: "run_command", Command: tc.cmd}) {
			t.Errorf("MatchAgyPermissionRule(%q, %q) = false, want true", tc.rule, tc.cmd)
		}
	}

	rejected := []struct {
		name string
		rule form.AgyPermissionRule
		tool string
		cmd  string
	}{
		{"wrong tool", wfRule, "read_file", "/bin/wf"},
		{"empty command", wfRule, "run_command", ""},
		{"binary prefix boundary", wfRule, "run_command", "/bin/wf-evil done"},
		{"subcommand mismatch", gitStatusRule, "run_command", "git commit -m x"},
		{"subcommand prefix boundary", gitStatusRule, "run_command", "git statusx"},
		{"missing subcommand", gitStatusRule, "run_command", "git"},
		{"semicolon chain", wfRule, "run_command", "/bin/wf done; rm -rf /"},
		{"and chain", wfRule, "run_command", "/bin/wf done && rm -rf /"},
		{"or chain", wfRule, "run_command", "/bin/wf done || rm -rf /"},
		{"pipe chain", wfRule, "run_command", "/bin/wf status | cat"},
		{"background amp", wfRule, "run_command", "/bin/wf done &"},
		{"backtick unquoted", wfRule, "run_command", "/bin/wf done `whoami`"},
		{"backtick double-quoted", wfRule, "run_command", `"/bin/wf" done "` + "`whoami`" + `"`},
		{"dollar-paren unquoted", wfRule, "run_command", "/bin/wf done $(whoami)"},
		{"dollar-paren double-quoted", wfRule, "run_command", `"/bin/wf" done "$(whoami)"`},
		{"variable expansion", wfRule, "run_command", "/bin/wf done $HOME"},
		{"newline chain", wfRule, "run_command", "/bin/wf done\nrm -rf /"},
		{"crlf chain", wfRule, "run_command", "/bin/wf done\r\nrm -rf /"},
		{"single-quoted newline", wfRule, "run_command", "/bin/wf failed --reason 'line1\nline2'"},
		{"output redirect", wfRule, "run_command", "/bin/wf status > /repo/clobber"},
		{"input redirect", wfRule, "run_command", "/bin/wf done < /etc/passwd"},
		{"unclosed quote", wfRule, "run_command", "/bin/wf 'unclosed"},
	}
	for _, tc := range rejected {
		if form.MatchAgyPermissionRule(tc.rule, form.AgyToolTarget{ToolName: tc.tool, Command: tc.cmd}) {
			t.Errorf("%s: MatchAgyPermissionRule(%q, tool=%q cmd=%q) = true, want false", tc.name, tc.rule, tc.tool, tc.cmd)
		}
	}

	// Verify command(...) deny helper also catches chained subcommands.
	rmDeny, err := form.ParseAgyPermissionRule("command(rm)")
	if err != nil {
		t.Fatal(err)
	}
	for _, chained := range []string{
		"rm -rf /tmp/x",
		"echo ok && rm -rf /tmp/x",
		"true || rm /tmp/x",
		"echo hi; rm /tmp/x",
		"ls | rm /tmp/x",
		"echo $(rm /tmp/x)",
		"echo `rm /tmp/x`",
	} {
		if !form.MatchAgyCommandDenyRule(rmDeny, chained) {
			t.Errorf("MatchAgyCommandDenyRule(%q, %q) = false, want true", rmDeny, chained)
		}
	}
	if form.MatchAgyCommandDenyRule(rmDeny, "echo 'rm -rf /tmp/x'") {
		t.Error("MatchAgyCommandDenyRule matched literal quoted text")
	}
}

func TestMatchAgyPermissionRuleFilesMCPAndBareTools(t *testing.T) {
	readRepo, _ := form.ParseAgyPermissionRule("read_file(/repo/**)")
	writeRepoDir, _ := form.ParseAgyPermissionRule("write_file(/repo)")
	writeState, _ := form.ParseAgyPermissionRule("write_file(/state/**)")
	editGo, _ := form.ParseAgyPermissionRule("edit_file(/repo/src/**/*.go)")
	mcpWild, _ := form.ParseAgyPermissionRule("mcp(ext/*)")
	mcpExact, _ := form.ParseAgyPermissionRule("mcp(herdr-threads/thread_list)")
	mcpDouble, _ := form.ParseAgyPermissionRule("mcp__alpha__ping")
	bareWeb, _ := form.ParseAgyPermissionRule("WebSearch")

	cases := []struct {
		name   string
		rule   form.AgyPermissionRule
		target form.AgyToolTarget
		want   bool
	}{
		{"read nested file", readRepo, form.AgyToolTarget{ToolName: "read_file", Path: "/repo/a/b/main.go"}, true},
		{"read top file", readRepo, form.AgyToolTarget{ToolName: "read_file", Path: "/repo/README.md"}, true},
		{"read dir itself does not match /**", readRepo, form.AgyToolTarget{ToolName: "read_file", Path: "/repo"}, false},
		{"write exact dir rule", writeRepoDir, form.AgyToolTarget{ToolName: "write_file", Path: "/repo"}, true},
		{"read sibling prefix rejected", readRepo, form.AgyToolTarget{ToolName: "read_file", Path: "/repo-other/main.go"}, false},
		{"read dotdot traversal rejected", readRepo, form.AgyToolTarget{ToolName: "read_file", Path: "/repo/../etc/passwd"}, false},
		{"read rule does not match write_file", readRepo, form.AgyToolTarget{ToolName: "write_file", Path: "/repo/main.go"}, false},
		{"write state file", writeState, form.AgyToolTarget{ToolName: "write_file", Path: "/state/runs/r1/out/res.json"}, true},
		{"edit zero intermediate dirs", editGo, form.AgyToolTarget{ToolName: "edit_file", Path: "/repo/src/main.go"}, true},
		{"edit nested intermediate dirs", editGo, form.AgyToolTarget{ToolName: "edit_file", Path: "/repo/src/pkg/sub/main.go"}, true},
		{"edit wrong extension", editGo, form.AgyToolTarget{ToolName: "edit_file", Path: "/repo/src/pkg/README.md"}, false},
		{"mcp wildcard double underscore", mcpWild, form.AgyToolTarget{ToolName: "mcp__ext__query"}, true},
		{"mcp wildcard single underscore", mcpWild, form.AgyToolTarget{ToolName: "mcp_ext_query"}, true},
		{"mcp wildcard slash", mcpWild, form.AgyToolTarget{ToolName: "ext/query"}, true},
		{"mcp wildcard wrong server", mcpWild, form.AgyToolTarget{ToolName: "mcp__other__query"}, false},
		{"mcp exact hyphen server", mcpExact, form.AgyToolTarget{ToolName: "mcp_herdr-threads_thread_list"}, true},
		{"mcp exact wrong tool", mcpExact, form.AgyToolTarget{ToolName: "mcp_herdr-threads_thread_send"}, false},
		{"mcp__ rule matches agy single underscore", mcpDouble, form.AgyToolTarget{ToolName: "mcp_alpha_ping"}, true},
		{"bare tool match", bareWeb, form.AgyToolTarget{ToolName: "WebSearch"}, true},
		{"bare tool mismatch", bareWeb, form.AgyToolTarget{ToolName: "WebFetch"}, false},
	}
	for _, tc := range cases {
		if got := form.MatchAgyPermissionRule(tc.rule, tc.target); got != tc.want {
			t.Errorf("%s: MatchAgyPermissionRule(%q, %+v) = %v, want %v", tc.name, tc.rule, tc.target, got, tc.want)
		}
	}

	if got := form.ResolveAgyToolPath("sub/file.go", "/repo"); got != "/repo/sub/file.go" {
		t.Fatalf("ResolveAgyToolPath relative = %q, want /repo/sub/file.go", got)
	}
	if got := form.ResolveAgyToolPath("/state/../state/out.json", "/repo"); got != "/state/out.json" {
		t.Fatalf("ResolveAgyToolPath absolute = %q, want /state/out.json", got)
	}
}
