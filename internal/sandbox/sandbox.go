// Package sandbox is the `nabu sandbox` mode: the personal space of one user
// (FTR.NAB.CMN-0001 arch §5.2, tech §7). It downloads the files of the space
// through the internal API, serves the agent's tools over the relay channel it
// opens itself, uploads changes after a quiet period and does a final upload
// before it stops. It has no S3 credentials and no inbound ports.
package sandbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/GreenOnGrey/nabu-core/internal/relay"
	"github.com/GreenOnGrey/nabu-core/internal/workspace"
)

// Config configures a sandbox.
type Config struct {
	UserID         string
	Root           string // /work
	SandboxToken   string // sync with the api
	WorkspaceToken string // relay channel
	RelayURL       string
	APIURL         string
	Exclude        []string
	// Ephemeral sandboxes (service runs) keep nothing: no restore, no sync.
	Ephemeral   bool
	WorkspaceID string
	Quiet       time.Duration // 5 s
	Batch       int           // 50 files
	PullEvery   time.Duration
	// FTR.NAB.CMN-0008: the profile the sandbox runs and the token of a run's
	// temporary sandbox; with them the sandbox reports missing packages.
	Profile  string
	RunToken string
	// FTR.HMR.CMN-0007 tech §2.5: the run and whether it has a working copy.
	RunID string
	Files bool
}

type entry struct {
	size  int64
	mtime time.Time
	sha   string
}

// Sandbox syncs the working copy.
type Sandbox struct {
	cfg  Config
	http *http.Client

	mu        sync.Mutex
	known     map[string]entry // what the space has, as of the last sync
	readOnly  map[string]bool  // project files read-only for the agent
	lastLocal time.Time        // last time a local change was seen
}

// New creates a sandbox.
func New(cfg Config) *Sandbox {
	if cfg.Quiet <= 0 {
		cfg.Quiet = 5 * time.Second
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 50
	}
	if cfg.PullEvery <= 0 {
		cfg.PullEvery = 15 * time.Second
	}
	return &Sandbox{cfg: cfg, http: &http.Client{Timeout: 5 * time.Minute}, known: map[string]entry{}, readOnly: map[string]bool{}}
}

// Excluded reports whether a path is not synced (SPC-06): directory patterns
// end with "/", others match the base name.
// systemPath reports whether the server owns the path: the context and the
// delivered skills are replaced regardless of a local edit (FTR.NAB.SPC-0001 R11).
func systemPath(p string) bool {
	p = strings.TrimPrefix(filepath.ToSlash(p), "./")
	if p == ".context" || strings.HasPrefix(p, ".context/") {
		return true
	}
	if p == ".skills" || strings.HasPrefix(p, ".skills/") {
		return p != ".skills/own" && !strings.HasPrefix(p, ".skills/own/")
	}
	return false
}

func Excluded(rel string, patterns []string) bool {
	rel = filepath.ToSlash(rel)
	for _, p := range patterns {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if dir, ok := strings.CutSuffix(p, "/"); ok {
			if rel == dir || strings.HasPrefix(rel, dir+"/") || strings.Contains(rel, "/"+dir+"/") {
				return true
			}
			continue
		}
		if ok, _ := path.Match(p, path.Base(rel)); ok {
			return true
		}
	}
	return false
}

type remoteFile struct {
	Path     string `json:"path"`
	Size     int64  `json:"size"`
	SHA256   string `json:"sha256"`
	ReadOnly bool   `json:"readOnly,omitempty"`
}

// errObjectMissing is the answer of the api for a manifest entry whose object
// is gone (SPC-02): the sandbox skips such an entry and drops it from the space.
var errObjectMissing = errors.New("space object is missing")

// apiError is a non-2xx answer of the internal spaces api.
type apiError struct {
	Method, Op string
	Status     int
	Body       string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("%s %s: %d %s", e.Method, e.Op, e.Status, e.Body)
}

func (s *Sandbox) api(ctx context.Context, method, op, p string, body io.Reader, hdr map[string]string) (*http.Response, error) {
	u := s.cfg.APIURL + "/internal/v1/spaces/" + s.cfg.UserID + "/" + op
	if p != "" {
		u += "?path=" + url.QueryEscape(p)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return nil, err
	}
	// a file goes with its length: the api then streams it to S3 with a known size
	if f, ok := body.(*os.File); ok {
		if st, err := f.Stat(); err == nil {
			req.ContentLength = st.Size()
		}
	}
	req.Header.Set("Authorization", "Bearer "+s.cfg.SandboxToken)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return nil, &apiError{Method: method, Op: op, Status: resp.StatusCode, Body: strings.TrimSpace(string(b))}
	}
	return resp, nil
}

func (s *Sandbox) manifest(ctx context.Context) ([]remoteFile, error) {
	resp, err := s.api(ctx, http.MethodGet, "manifest", "", nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var m []remoteFile
	return m, json.NewDecoder(resp.Body).Decode(&m)
}

func (s *Sandbox) download(ctx context.Context, f remoteFile) error {
	resp, err := s.api(ctx, http.MethodGet, "objects", f.Path, nil, nil)
	if err != nil {
		var ae *apiError
		if errors.As(err, &ae) && ae.Status == http.StatusNotFound {
			return fmt.Errorf("%w: %v", errObjectMissing, err)
		}
		return err
	}
	defer resp.Body.Close()
	dst := filepath.Join(s.cfg.Root, filepath.FromSlash(f.Path))
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmp := dst + ".nabu-download"
	out, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, resp.Body); err != nil {
		out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		return err
	}
	st, err := os.Stat(dst)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.known[f.Path] = entry{size: st.Size(), mtime: st.ModTime(), sha: f.SHA256}
	if f.ReadOnly {
		s.readOnly[f.Path] = true
	} else {
		delete(s.readOnly, f.Path)
	}
	s.mu.Unlock()
	return nil
}

func (s *Sandbox) isReadOnly(rel string) bool {
	rel = strings.TrimPrefix(filepath.ToSlash(rel), "./")
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readOnly[rel]
}

func (s *Sandbox) isReadOnlyTree(rel string) bool {
	rel = strings.TrimPrefix(filepath.ToSlash(rel), "./")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readOnly[rel] {
		return true
	}
	for p := range s.readOnly {
		if strings.HasPrefix(p, rel+"/") {
			return true
		}
	}
	return false
}

func (s *Sandbox) readOnlyPaths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.readOnly))
	for p := range s.readOnly {
		out = append(out, p)
	}
	return out
}

func (s *Sandbox) restoreReadOnly(ctx context.Context, rels []string) error {
	for _, rel := range rels {
		resp, err := s.api(ctx, http.MethodGet, "objects", rel, nil, nil)
		if err != nil {
			return err
		}
		data, rerr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if rerr != nil {
			return rerr
		}
		dst := filepath.Join(s.cfg.Root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		tmp := dst + ".nabu-restore"
		if err := os.WriteFile(tmp, data, 0o644); err != nil {
			return err
		}
		if err := os.Rename(tmp, dst); err != nil {
			return err
		}
		st, err := os.Stat(dst)
		if err != nil {
			return err
		}
		sum, _ := fileSHA(dst)
		s.mu.Lock()
		s.known[rel] = entry{size: st.Size(), mtime: st.ModTime(), sha: sum}
		s.readOnly[rel] = true
		s.mu.Unlock()
	}
	return nil
}

// Restore downloads every file of the manifest (SPC-02). A manifest entry
// whose object is missing in S3 is stale: it is skipped and removed from the
// space, instead of blocking the start of the sandbox forever.
func (s *Sandbox) Restore(ctx context.Context) error {
	m, err := s.manifest(ctx)
	if err != nil {
		return err
	}
	for _, f := range m {
		if Excluded(f.Path, s.cfg.Exclude) {
			continue
		}
		if err := s.download(ctx, f); err != nil {
			if errors.Is(err, errObjectMissing) {
				slog.Warn("space object is missing, skipped", "path", f.Path, "err", err)
				s.dropStale(ctx, f.Path)
				continue
			}
			return fmt.Errorf("restore %s: %w", f.Path, err)
		}
	}
	slog.Info("space restored", "files", len(m))
	return nil
}

// dropStale deletes the manifest row of a missing object so the next manifest
// no longer names it. A failure is logged and left for the next sync to retry.
func (s *Sandbox) dropStale(ctx context.Context, p string) {
	resp, err := s.api(ctx, http.MethodDelete, "objects", p, nil, nil)
	if err != nil {
		slog.Warn("drop stale space entry", "path", p, "err", err)
		return
	}
	resp.Body.Close()
}

// scan lists the local files with size and modification time.
func (s *Sandbox) scan() (map[string]entry, error) {
	out := map[string]entry{}
	err := filepath.WalkDir(s.cfg.Root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, _ := filepath.Rel(s.cfg.Root, p)
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if Excluded(rel, s.cfg.Exclude) || strings.HasSuffix(rel, ".nabu-download") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		out[rel] = entry{size: info.Size(), mtime: info.ModTime()}
		return nil
	})
	return out, err
}

type change struct {
	path    string
	deleted bool
}

func (s *Sandbox) changes(local map[string]entry) []change {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []change
	for p, e := range local {
		if s.readOnly[p] {
			continue
		}
		k, ok := s.known[p]
		if !ok || k.size != e.size || !k.mtime.Equal(e.mtime) {
			out = append(out, change{path: p})
		}
	}
	for p := range s.known {
		if s.readOnly[p] {
			continue
		}
		if _, ok := local[p]; !ok {
			out = append(out, change{path: p, deleted: true})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].path < out[j].path })
	return out
}

func fileSHA(p string) (string, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// upload sends up to Batch changes; it returns how many were sent.
func (s *Sandbox) upload(ctx context.Context, cs []change) (int, error) {
	n := 0
	for _, c := range cs {
		if n >= s.cfg.Batch {
			break
		}
		if s.isReadOnly(c.path) {
			continue
		}
		n++
		if c.deleted {
			resp, err := s.api(ctx, http.MethodDelete, "objects", c.path, nil, nil)
			if err != nil {
				return n, err
			}
			resp.Body.Close()
			s.mu.Lock()
			delete(s.known, c.path)
			s.mu.Unlock()
			continue
		}
		abs := filepath.Join(s.cfg.Root, filepath.FromSlash(c.path))
		st, err := os.Stat(abs)
		if err != nil {
			continue // removed meanwhile; the next scan sees it
		}
		sum, err := fileSHA(abs)
		if err != nil {
			continue
		}
		s.mu.Lock()
		k, ok := s.known[c.path]
		s.mu.Unlock()
		if ok && k.sha == sum {
			s.mu.Lock()
			s.known[c.path] = entry{size: st.Size(), mtime: st.ModTime(), sha: sum}
			s.mu.Unlock()
			continue
		}
		f, err := os.Open(abs)
		if err != nil {
			continue
		}
		resp, err := s.api(ctx, http.MethodPut, "objects", c.path, f, map[string]string{"X-Sha256": sum})
		f.Close()
		if err != nil {
			if strings.Contains(err.Error(), "space_quota_exceeded") {
				slog.Warn("space quota exceeded, file not uploaded", "path", c.path)
				s.mu.Lock()
				s.known[c.path] = entry{size: st.Size(), mtime: st.ModTime(), sha: sum} // do not retry until it changes
				s.mu.Unlock()
				continue
			}
			return n, err
		}
		resp.Body.Close()
		s.mu.Lock()
		s.known[c.path] = entry{size: st.Size(), mtime: st.ModTime(), sha: sum}
		s.mu.Unlock()
	}
	return n, nil
}

// Flush uploads every pending change (before stopping: tech §7).
func (s *Sandbox) Flush(ctx context.Context) error {
	for {
		local, err := s.scan()
		if err != nil {
			return err
		}
		cs := s.changes(local)
		if len(cs) == 0 {
			return nil
		}
		if _, err := s.upload(ctx, cs); err != nil {
			return err
		}
	}
}

// pull applies changes the user made on the site (SPC-09): files whose remote
// hash differs from what was synced, and files deleted remotely, unless the
// local copy changed since.
func (s *Sandbox) pull(ctx context.Context, local map[string]entry) error {
	m, err := s.manifest(ctx)
	if err != nil {
		return err
	}
	remote := map[string]remoteFile{}
	for _, f := range m {
		remote[f.Path] = f
	}
	s.mu.Lock()
	for p, f := range remote {
		if f.ReadOnly {
			s.readOnly[p] = true
		} else {
			delete(s.readOnly, p)
		}
	}
	s.mu.Unlock()
	for _, f := range m {
		if Excluded(f.Path, s.cfg.Exclude) {
			continue
		}
		s.mu.Lock()
		k, ok := s.known[f.Path]
		ro := s.readOnly[f.Path]
		s.mu.Unlock()
		l, hasLocal := local[f.Path]
		if ro {
			if !hasLocal || !ok || l.size != k.size || !l.mtime.Equal(k.mtime) {
				if err := s.download(ctx, f); err != nil {
					slog.Warn("pull read-only", "path", f.Path, "err", err)
				}
			}
			continue
		}
		if ok && k.sha == f.SHA256 {
			continue
		}
		if !systemPath(f.Path) && hasLocal && ok && (l.size != k.size || !l.mtime.Equal(k.mtime)) {
			continue // changed on both sides: the agent's copy wins and is uploaded
		}
		if err := s.download(ctx, f); err != nil {
			slog.Warn("pull", "path", f.Path, "err", err)
			if errors.Is(err, errObjectMissing) {
				s.dropStale(ctx, f.Path)
			}
		}
	}
	s.mu.Lock()
	var gone []string
	for p, k := range s.known {
		if _, ok := remote[p]; !ok {
			if systemPath(p) {
				gone = append(gone, p)
				continue
			}
			if l, ok := local[p]; ok && l.size == k.size && l.mtime.Equal(k.mtime) {
				gone = append(gone, p)
			}
		}
	}
	for _, p := range gone {
		delete(s.known, p)
		delete(s.readOnly, p)
	}
	s.mu.Unlock()
	for _, p := range gone {
		_ = os.Remove(filepath.Join(s.cfg.Root, filepath.FromSlash(p)))
	}
	return nil
}

// Sync uploads changes after the quiet period and pulls remote changes until ctx ends.
func (s *Sandbox) Sync(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	lastPull := time.Now()
	var prevSig string
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		local, err := s.scan()
		if err != nil {
			continue
		}
		cs := s.changes(local)
		sig := signature(cs, local)
		if sig != prevSig {
			prevSig = sig
			s.lastLocal = time.Now()
		}
		if len(cs) > 0 && time.Since(s.lastLocal) >= s.cfg.Quiet {
			if _, err := s.upload(ctx, cs); err != nil {
				slog.Warn("upload", "err", err)
			}
			// what was just uploaded is known now: the pull below must not take it for a local change
			if local, err = s.scan(); err != nil {
				continue
			}
		}
		// SPC-09: the pull has a clock of its own. While it waited for the upload path to be free, a sandbox that
		// writes all the time (a long answer, a build) never saw the files the user uploaded: the agent polled
		// attachments/ for minutes with the file already in the space.
		if time.Since(lastPull) >= s.cfg.PullEvery {
			lastPull = time.Now()
			if err := s.pull(ctx, local); err != nil {
				slog.Warn("pull", "err", err)
			}
		}
	}
}

func signature(cs []change, local map[string]entry) string {
	ordered := append([]change(nil), cs...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].path < ordered[j].path })
	var b bytes.Buffer
	for _, c := range ordered {
		e := local[c.path]
		fmt.Fprintf(&b, "%s|%v|%d|%d;", c.path, c.deleted, e.size, e.mtime.UnixNano())
	}
	return b.String()
}

// Run restores the space, connects to the relay and syncs until ctx ends,
// then does the final upload (60 seconds).
func Run(ctx context.Context, cfg Config) error {
	if err := os.MkdirAll(cfg.Root, 0o755); err != nil {
		return err
	}
	s := New(cfg)
	if !cfg.Ephemeral {
		if err := s.Restore(ctx); err != nil {
			slog.Error("restore", "err", err)
			s.reportStartFailure(ctx, "fetch_files", err)
			return err
		}
	}
	ws := &workspace.Workspace{Root: cfg.Root, Token: cfg.WorkspaceToken, Env: workspace.SandboxEnv(cfg.Root),
		OnMissing: s.reportMissing, SpaceWait: !cfg.Ephemeral,
		ReadOnlyFile: s.isReadOnly, ReadOnlyTree: s.isReadOnlyTree,
		ReadOnlyPaths: s.readOnlyPaths, RestoreReadOnly: s.restoreReadOnly} // read-only project files (FTR.NAB.PRJ-0001 R9/R11/R15)
	if cfg.Ephemeral && cfg.Files {
		m, err := s.fetchFiles(ctx)
		if err != nil {
			slog.Error("working copy", "err", err)
			s.reportStartFailure(ctx, "fetch_files", err) // the pod dies with the run: the reason must outlive it
			os.Exit(3)                                    // the engine ends the run with workspace_not_connected
		}
		ws.Changes = func(ctx context.Context) (any, error) { return s.uploadChanges(ctx, m) }
		ws.Changed = func() (bool, error) { return s.hasChanges(m) }
	}
	if !cfg.Ephemeral {
		ws.Heartbeat = s.heartbeat
	}
	wsID := cfg.WorkspaceID
	if wsID == "" {
		wsID = "sandbox-" + cfg.UserID
	}
	client := &relay.Client{URL: cfg.RelayURL, Token: cfg.WorkspaceToken, WorkspaceID: wsID, Kind: "sandbox",
		Handler: ws.Handler(), HandlerToken: cfg.WorkspaceToken}
	if cfg.Ephemeral {
		return client.Run(ctx)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = client.Run(ctx) }()
	go func() { defer wg.Done(); s.Sync(ctx) }()
	<-ctx.Done()
	wg.Wait()
	fctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := s.Flush(fctx); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("final upload failed", "err", err)
		return err
	}
	slog.Info("final upload done")
	return nil
}

// reportStartFailure tells the api why the sandbox could not come up: its pod is
// deleted with the run, so the reason is kept where the engine and the relay read
// it (FTR.NAB.CMN-0008 R20).
func (s *Sandbox) reportStartFailure(ctx context.Context, reason string, failure error) {
	tok := s.cfg.SandboxToken
	if s.cfg.Ephemeral {
		tok = s.cfg.RunToken
	}
	if tok == "" || s.cfg.APIURL == "" {
		return
	}
	b, _ := json.Marshal(map[string]any{"profile": s.cfg.Profile,
		"startError": map[string]string{"reason": reason, "detail": failure.Error()}})
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.APIURL+"/internal/v1/sandbox/signals", bytes.NewReader(b))
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		slog.Warn("start failure not reported", "err", err)
		return
	}
	resp.Body.Close()
}

// reportMissing sends the modules and commands a command did not find to the
// api (FTR.NAB.CMN-0008 R11). It never affects the command.
func (s *Sandbox) reportMissing(items []workspace.Missing) {
	tok := s.cfg.SandboxToken
	if s.cfg.Ephemeral {
		tok = s.cfg.RunToken
	}
	if tok == "" || s.cfg.APIURL == "" {
		return
	}
	b, _ := json.Marshal(map[string]any{"profile": s.cfg.Profile, "items": items})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.APIURL+"/internal/v1/sandbox/signals", bytes.NewReader(b))
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		slog.Debug("missing packages not reported", "err", err)
		return
	}
	resp.Body.Close()
}

// heartbeat keeps the space active while a command runs (tech §5.4).
func (s *Sandbox) heartbeat() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if resp, err := s.api(ctx, http.MethodPost, "heartbeat", "", nil, nil); err == nil {
		resp.Body.Close()
	}
}
