package sandbox

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// SPC-09: the working copy takes the files the user uploaded even while the sandbox has changes of its own. The pull
// waited for the upload path to be free, and a tick with a pending change went on with the upload: a sandbox whose
// agent keeps writing (a long answer, a build) never saw the uploaded file, and the agent polled attachments/ for
// minutes with the file already in the space.
func TestSyncPullsWhileUploading(t *testing.T) {
	const user = "u1"
	var pulls, uploads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/internal/v1/spaces/"+user+"/manifest":
			pulls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]remoteFile{{Path: "attachments/upload.zip", Size: 4, SHA256: "abc"}})
		case r.Method == http.MethodGet && r.URL.Path == "/internal/v1/spaces/"+user+"/objects":
			_, _ = w.Write([]byte("data"))
		case r.Method == http.MethodPut:
			uploads.Add(1)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "build"), 0o755); err != nil {
		t.Fatal(err)
	}
	// a change of the agent stands from the start: the first tick has it pending and its quiet period has not passed
	if err := os.WriteFile(filepath.Join(root, "build", "local.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := New(Config{UserID: user, Root: root, APIURL: srv.URL, SandboxToken: "t", Quiet: time.Minute, PullEvery: time.Second})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.Sync(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	// one tick is a second: the file must come while the change of the agent still waits for its quiet period
	deadline := time.Now().Add(1500 * time.Millisecond)
	for {
		if _, err := os.Stat(filepath.Join(root, "attachments", "upload.zip")); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the uploaded file did not reach the working copy: manifests %d, uploads %d", pulls.Load(), uploads.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// SPC-02: a manifest entry whose object is gone in S3 is skipped and dropped
// from the space; the rest of the files still reach the working copy and the
// sandbox starts. A missing object must not block the whole workspace.
func TestRestoreSkipsMissingObject(t *testing.T) {
	const user = "u1"
	var mu sync.Mutex
	var deleted []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/internal/v1/spaces/"+user+"/manifest":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]remoteFile{
				{Path: "missing.md", Size: 3, SHA256: "gone"},
				{Path: "attachments/kept.txt", Size: 4, SHA256: "abc"},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/internal/v1/spaces/"+user+"/objects":
			if r.URL.Query().Get("path") == "missing.md" {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"file not found"}}`))
				return
			}
			_, _ = w.Write([]byte("data"))
		case r.Method == http.MethodDelete && r.URL.Path == "/internal/v1/spaces/"+user+"/objects":
			mu.Lock()
			deleted = append(deleted, r.URL.Query().Get("path"))
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	root := t.TempDir()
	s := New(Config{UserID: user, Root: root, APIURL: srv.URL, SandboxToken: "t"})
	if err := s.Restore(context.Background()); err != nil {
		t.Fatalf("restore with a stale manifest entry: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(root, "attachments", "kept.txt"))
	if err != nil || string(got) != "data" {
		t.Fatalf("restored file: %q %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(root, "missing.md")); !os.IsNotExist(err) {
		t.Fatalf("missing object must not create a local file: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(deleted) != 1 || deleted[0] != "missing.md" {
		t.Fatalf("stale manifest entry was not dropped: %v", deleted)
	}
}

// SPC-02: failures other than a missing object still stop the restore.
func TestRestoreFailsOnServerError(t *testing.T) {
	const user = "u1"
	var deletes atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/internal/v1/spaces/"+user+"/manifest":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]remoteFile{{Path: "kept.txt", Size: 4, SHA256: "abc"}})
		case r.Method == http.MethodGet && r.URL.Path == "/internal/v1/spaces/"+user+"/objects":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("storage down"))
		case r.Method == http.MethodDelete:
			deletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	root := t.TempDir()
	s := New(Config{UserID: user, Root: root, APIURL: srv.URL, SandboxToken: "t"})
	if err := s.Restore(context.Background()); err == nil {
		t.Fatal("restore must fail on a non-404 download error")
	}
	if n := deletes.Load(); n != 0 {
		t.Fatalf("a server error must not drop the manifest entry: %d deletes", n)
	}
}
