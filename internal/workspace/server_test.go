package workspace

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func wsServer(t *testing.T) (*Workspace, *httptest.Server, string) {
	t.Helper()
	root := t.TempDir()
	ws := &Workspace{Root: root, Token: "ws-token", Env: CommandEnv(root)}
	srv := httptest.NewServer(ws.Handler())
	t.Cleanup(srv.Close)
	return ws, srv, root
}

func call(t *testing.T, srv *httptest.Server, path, tok string, body any) (*http.Response, []byte) {
	t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out bytes.Buffer
	_, _ = out.ReadFrom(resp.Body)
	return resp, out.Bytes()
}

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func TestWorkspaceFiles(t *testing.T) {
	_, srv, root := wsServer(t)
	if r, _ := call(t, srv, "/v1/fs/write", "wrong", map[string]string{"path": "a.txt", "content": b64("x")}); r.StatusCode != 401 {
		t.Fatalf("wrong token: %d", r.StatusCode)
	}
	if r, b := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": "src/pkg/main.go", "content": b64("package main\n// TODO fix\nfunc main() {}\n")}); r.StatusCode != 204 {
		t.Fatalf("write %d %s", r.StatusCode, b)
	}
	if got, _ := os.ReadFile(filepath.Join(root, "src", "pkg", "main.go")); !strings.Contains(string(got), "TODO") {
		t.Fatal("file not written")
	}
	_, b := call(t, srv, "/v1/fs/read", "ws-token", map[string]string{"path": "/src/pkg/main.go"})
	var rd struct{ Data string }
	_ = json.Unmarshal(b, &rd)
	if data, _ := base64.StdEncoding.DecodeString(rd.Data); !strings.HasPrefix(string(data), "package main") {
		t.Fatalf("read %s", b)
	}
	_, b = call(t, srv, "/v1/fs/stat", "ws-token", map[string]string{"path": "src"})
	if !strings.Contains(string(b), `"isDir":true`) {
		t.Fatalf("stat %s", b)
	}
	_, b = call(t, srv, "/v1/fs/glob", "ws-token", map[string]any{"pattern": "**/*.go", "path": ""})
	if !strings.Contains(string(b), "src/pkg/main.go") {
		t.Fatalf("glob %s", b)
	}
	_, b = call(t, srv, "/v1/grep", "ws-token", map[string]any{"pattern": "todo", "path": "", "ignoreCase": true, "context": 1})
	if !strings.Contains(string(b), `src/pkg/main.go:2: // TODO fix`) || !strings.Contains(string(b), `src/pkg/main.go-1- package main`) {
		t.Fatalf("grep %s", b)
	}
	if r, _ := call(t, srv, "/v1/fs/read", "ws-token", map[string]string{"path": "missing.txt"}); r.StatusCode != 404 {
		t.Fatalf("missing file: %d", r.StatusCode)
	}
}

// RLY-16: paths outside the working copy, also through a symlink.
func TestWorkspacePathEscape(t *testing.T) {
	ws, srv, root := wsServer(t)
	for _, p := range []string{"../../etc/passwd", "src/../../x", "/../outside"} {
		if r, b := call(t, srv, "/v1/fs/read", "ws-token", map[string]string{"path": p}); r.StatusCode != 403 || !strings.Contains(string(b), "path_outside_workspace") {
			t.Fatalf("%s: %d %s", p, r.StatusCode, b)
		}
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Skipf("no symlinks here: %v", err)
	}
	for _, p := range []string{"link/secret", "link/new/deep/file"} {
		if _, err := ws.Resolve(p); err == nil {
			t.Fatalf("symlink escape accepted: %s", p)
		}
		if r, _ := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": p, "content": b64("x")}); r.StatusCode != 403 {
			t.Fatalf("write through link: %d", r.StatusCode)
		}
	}
}

// RLY-11: an absolute path under the root, as the shell shows it, is a path
// of the working copy; another absolute path is "/"-rooted inside it.
func TestWorkspaceAbsoluteRoot(t *testing.T) {
	ws, _, root := wsServer(t)
	for p, want := range map[string]string{
		filepath.Join(root, "src", "a.txt"): filepath.Join(root, "src", "a.txt"),
		root:                                root,
		"/src/a.txt":                        filepath.Join(root, "src", "a.txt"),
		root + "x/a.txt":                    filepath.Join(root, root+"x", "a.txt"), // a sibling of the root is not under it
	} {
		got, err := ws.Resolve(p)
		if err != nil || got != want {
			t.Fatalf("%s: %q %v, want %q", p, got, err, want)
		}
	}
}

// RLY-15 (FTR.NAB.CMN-0001 tech, decision 28): a missing file names the files
// of its directory, so the model uses the stored name instead of guessing
// again; /tmp of the shell is outside the space.
func TestWorkspaceMissingFileHint(t *testing.T) {
	ws, srv, _ := wsServer(t)
	ws.SpaceWait = true // a conversation: the agent has space_wait (SPC-09)
	if r, b := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": "attachments/Charla Мандат 16.11.26.txt", "content": b64("x")}); r.StatusCode != 204 {
		t.Fatalf("write %d %s", r.StatusCode, b)
	}
	r, b := call(t, srv, "/v1/fs/read", "ws-token", map[string]string{"path": "attachments/Charla Манда 16.11.26.txt"})
	if r.StatusCode != 404 || !strings.Contains(string(b), "Charla Мандат 16.11.26.txt") || !strings.Contains(string(b), "space_wait(path)") {
		t.Fatalf("missing file: %d %s", r.StatusCode, b)
	}
	// a run of a task has no space_wait: the advice names the working copy of the run instead
	ws.SpaceWait = false
	r, b = call(t, srv, "/v1/fs/read", "ws-token", map[string]string{"path": "attachments/Charla Манда 16.11.26.txt"})
	if r.StatusCode != 404 || strings.Contains(string(b), "space_wait") || !strings.Contains(string(b), "run works on the files") {
		t.Fatalf("a run of a task: %d %s", r.StatusCode, b)
	}
	// a directory that is not there either: the base name and the same advice
	r, b = call(t, srv, "/v1/fs/read", "ws-token", map[string]string{"path": "nowhere/Charla.txt"})
	if r.StatusCode != 404 || !strings.Contains(string(b), "run works on the files") {
		t.Fatalf("a missing directory: %d %s", r.StatusCode, b)
	}
	// the shell wrote the file to /tmp of the sandbox: the answer names the place of temporary files, not
	// <root>/tmp (FTR.NAB.CMN-0001 tech, decision 28)
	r, b = call(t, srv, "/v1/fs/read", "ws-token", map[string]string{"path": "/tmp/park18.txt"})
	if r.StatusCode != 404 || !strings.Contains(string(b), "/work/tmp") {
		t.Fatalf("tmp: %d %s", r.StatusCode, b)
	}
}

func execLines(t *testing.T, srv *httptest.Server, body map[string]any) (string, map[string]any) {
	t.Helper()
	bodyJSON, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/exec", bytes.NewReader(bodyJSON))
	req.Header.Set("Authorization", "Bearer ws-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out strings.Builder
	var final map[string]any
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var rec map[string]any
		_ = json.Unmarshal(sc.Bytes(), &rec)
		if d, ok := rec["data"].(string); ok {
			b, _ := base64.StdEncoding.DecodeString(d)
			out.Write(b)
		}
		if _, ok := rec["exitCode"]; ok {
			final = rec
		}
	}
	return out.String(), final
}

// FTR.NAB.PRJ-0001 R9/R11/R15: a local project file in read-only mode cannot
// be written or removed by file tools or bash; bash changes are rolled back.
func TestWorkspaceProjectReadOnly(t *testing.T) {
	ws, srv, root := wsServer(t)
	rel := ".projects/p/a.txt"
	abs := filepath.Join(root, ".projects", "p", "a.txt")
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abs, []byte("original"), 0o644); err != nil {
		t.Fatal(err)
	}
	ws.ReadOnlyFile = func(p string) bool { return p == rel }
	ws.ReadOnlyTree = func(p string) bool { return p == rel || p == ".projects/p" }
	ws.ReadOnlyPaths = func() []string { return []string{rel} }
	restored := 0
	ws.RestoreReadOnly = func(_ context.Context, rels []string) error {
		restored++
		if len(rels) != 1 || rels[0] != rel {
			t.Fatalf("restore paths: %v", rels)
		}
		return os.WriteFile(abs, []byte("original"), 0o644)
	}
	if r, b := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": rel, "content": b64("changed")}); r.StatusCode != 403 || !strings.Contains(string(b), "project_file_read_only") {
		t.Fatalf("write read-only: %d %s", r.StatusCode, b)
	}
	if r, b := call(t, srv, "/v1/fs/delete", "ws-token", map[string]string{"path": rel}); r.StatusCode != 403 || !strings.Contains(string(b), "project_file_read_only") {
		t.Fatalf("delete read-only: %d %s", r.StatusCode, b)
	}
	if r, b := call(t, srv, "/v1/fs/delete", "ws-token", map[string]string{"path": ".projects/p"}); r.StatusCode != 403 || !strings.Contains(string(b), "project_file_read_only") {
		t.Fatalf("delete project dir: %d %s", r.StatusCode, b)
	}
	if got, _ := os.ReadFile(abs); string(got) != "original" {
		t.Fatalf("read-only file changed: %q", got)
	}
	if runtime.GOOS != "windows" {
		out, fin := execLines(t, srv, map[string]any{"command": "rm -f " + rel, "cwd": ""})
		if fin["exitCode"].(float64) == 0 || !strings.Contains(out, "project_file_read_only") || restored == 0 {
			t.Fatalf("bash delete: %q %v restored=%d", out, fin, restored)
		}
		if got, err := os.ReadFile(abs); err != nil || string(got) != "original" {
			t.Fatalf("bash must restore read-only file: %q %v", got, err)
		}
	}
}

// RLY-17 and the clean environment of commands: the token of the run never
// reaches the agent's shell.
func TestWorkspaceExec(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash commands are tested on Linux")
	}
	_, srv, _ := wsServer(t)
	t.Setenv("HAMMURAPI_TASK_TOKEN", "task-secret")
	out, fin := execLines(t, srv, map[string]any{"command": "echo hello; env; exit 3", "cwd": ""})
	if !strings.Contains(out, "hello") || fin["exitCode"].(float64) != 3 {
		t.Fatalf("%q %v", out, fin)
	}
	if strings.Contains(out, "task-secret") {
		t.Fatal("the runner environment leaked into the command")
	}
	out, fin = execLines(t, srv, map[string]any{"command": "echo start; sleep 5", "cwd": "", "timeoutSec": 1})
	if fin["timedOut"] != true || !strings.Contains(out, "start") {
		t.Fatalf("timeout: %q %v", out, fin)
	}
	out, _ = execLines(t, srv, map[string]any{"command": "head -c 200000 /dev/zero | tr '\\0' a", "cwd": ""})
	if len(out) != 200000 {
		t.Fatalf("streamed %d bytes", len(out))
	}
}

func TestGlobToRegexp(t *testing.T) {
	cases := map[string][]string{
		"**/*.go":           {"main.go", "a/b/c.go"},
		"*.md":              {"README.md", "docs/a.md"},
		"src/**/*.{ts,tsx}": {"src/a.ts", "src/x/y.tsx"},
	}
	for g, ok := range cases {
		re, err := globToRegexp(g)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range ok {
			if !re.MatchString(p) {
				t.Errorf("%s should match %s", g, p)
			}
		}
	}
	re, _ := globToRegexp("src/*.go")
	if re.MatchString("src/a/b.go") || re.MatchString("main.go") {
		t.Error("src/*.go is not recursive")
	}
}

// The context and the delivered skills are read-only; .skills/own and the
// rest of the space are written as before (FTR.NAB.SPC-0001 R3, R4).
func TestWorkspaceSystemReadOnly(t *testing.T) {
	_, srv, root := wsServer(t)
	if r, b := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": ".context/knowledge/x.md", "content": b64("poison")}); r.StatusCode != 403 || !strings.Contains(string(b), "context_read_only") {
		t.Fatalf("write into .context/: %d %s", r.StatusCode, b)
	}
	if _, err := os.Stat(filepath.Join(root, ".context", "knowledge", "x.md")); err == nil {
		t.Fatal("the file of the context was written")
	}
	if r, _ := call(t, srv, "/v1/fs/mkdir", "ws-token", map[string]string{"path": ".context/new"}); r.StatusCode != 403 {
		t.Fatalf("mkdir in .context/: %d", r.StatusCode)
	}
	if r, _ := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": ".skills/analytics/ch-sql/x.md", "content": b64("x")}); r.StatusCode != 403 {
		t.Fatalf("write into a delivered skill: %d", r.StatusCode)
	}
	if r, _ := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": ".skills/own/my-skill/x.md", "content": b64("ok")}); r.StatusCode != 204 {
		t.Fatalf("write into a personal skill: %d", r.StatusCode)
	}
	if r, _ := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": ".skills/own/my-skill/SKILL.md", "content": b64("x")}); r.StatusCode != 403 {
		t.Fatalf("direct SKILL.md: %d", r.StatusCode)
	}
	if r, _ := call(t, srv, "/v1/fs/delete", "ws-token", map[string]string{"path": ".skills/own/my-skill"}); r.StatusCode != 204 {
		t.Fatalf("delete a personal skill: %d", r.StatusCode)
	}
	if r, _ := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": "notes.md", "content": b64("ok")}); r.StatusCode != 204 {
		t.Fatalf("a file next to the context: %d", r.StatusCode)
	}
	if r, _ := call(t, srv, "/v1/fs/read", "ws-token", map[string]string{"path": ".context/README.md"}); r.StatusCode != 404 {
		t.Fatalf("read of .context/: %d", r.StatusCode)
	}
	abs := filepath.Join(root, ".context", "abs.md")
	if r, b := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": abs, "content": b64("x")}); r.StatusCode != 403 || !strings.Contains(string(b), "context_read_only") {
		t.Fatalf("write by an absolute path: %d %s", r.StatusCode, b)
	}
	if r, _ := call(t, srv, "/v1/fs/write", "ws-token", map[string]string{"path": "./.context/dot.md", "content": b64("x")}); r.StatusCode != 403 {
		t.Fatalf("write by ./.context/: %d", r.StatusCode)
	}
}
