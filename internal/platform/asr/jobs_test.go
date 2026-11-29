package asr

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeBatch is the batch lane of the tests: submissions, states and cancellations of one process.
type fakeBatch struct {
	mu       sync.Mutex
	submits  int
	keys     []string
	states   []string // the answers of GET /jobs/{id}: done is appended when the list runs out
	failWith *JobError
	cancels  int
	unknown  bool
	running  bool // a job that never ends: the wait is bounded by the context of the caller
}

// next is called with the lock held: the handler owns it for the whole request.
func (f *fakeBatch) next() string {
	if len(f.states) > 0 {
		state := f.states[0]
		f.states = f.states[1:]
		return state
	}
	if f.running {
		return JobRunning
	}
	if f.failWith != nil {
		return JobFailed
	}
	return JobDone
}

func (f *fakeBatch) handler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/jobs":
			if _, _, err := r.FormFile("audio_file"); err != nil {
				t.Errorf("no audio: %v", err)
			}
			f.submits++
			f.keys = append(f.keys, r.Header.Get("Idempotency-Key"))
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(Job{ID: "j1", State: JobQueued, SubmittedAt: time.Now()})
		case r.Method == http.MethodGet && r.URL.Path == "/jobs/j1":
			if f.unknown {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": "job_unknown"})
				return
			}
			job := Job{ID: "j1", State: f.next()}
			switch job.State {
			case JobDone:
				job.Result = &Transcript{Text: "привет", Language: "ru", Engine: "gigaam", Model: "v4_rnnt",
					Segments: []Segment{{Start: 0, End: 2.5, Text: "привет"}}, Duration: 2.5}
			case JobFailed:
				job.Error = f.failWith
			}
			_ = json.NewEncoder(w).Encode(job)
		case r.Method == http.MethodDelete && r.URL.Path == "/jobs/j1":
			f.cancels++
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

// MET-JOB-01: a meeting is submitted with the audio and the key, then polled until the transcript is here.
func TestSubmitAndWait(t *testing.T) {
	fake := &fakeBatch{states: []string{JobQueued, JobRunning}}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	c := New(srv.URL)

	job, err := c.SubmitLong(context.Background(), strings.NewReader("audio"), "m.wav", "ru", "m-1/1")
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if job.ID != "j1" || job.State != JobQueued {
		t.Fatalf("%+v", job)
	}
	tr, err := c.WaitLong(context.Background(), job.ID, time.Millisecond, nil)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
	if tr.Text != "привет" || tr.Duration != 2.5 || tr.Engine != "gigaam" {
		t.Fatalf("%+v", tr)
	}
	if fake.submits != 1 || fake.keys[0] != "m-1/1" {
		t.Fatalf("submits %d keys %v", fake.submits, fake.keys)
	}
}

// MET-JOB-02: a failed job is an error of the lane with the code of the recogniser, and the text is not one.
func TestFailedJobIsAnError(t *testing.T) {
	fake := &fakeBatch{failWith: &JobError{Code: "audio_invalid", Message: "the recording could not be decoded"}}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()
	c := New(srv.URL)

	_, err := c.WaitLong(context.Background(), "j1", time.Millisecond, nil)
	if err == nil || !strings.Contains(err.Error(), "audio_invalid") {
		t.Fatalf("%v", err)
	}
}

// MET-JOB-03: a recogniser that does not know the job says so, and the caller submits the audio again.
func TestUnknownJob(t *testing.T) {
	fake := &fakeBatch{unknown: true}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()

	_, err := New(srv.URL).WaitLong(context.Background(), "j1", time.Millisecond, nil)
	if !errors.Is(err, ErrJobUnknown) {
		t.Fatalf("%v", err)
	}
}

// MET-JOB-04: a meeting dropped by the user cancels the job of the recogniser and stops the wait.
func TestCancelledMeetingCancelsTheJob(t *testing.T) {
	fake := &fakeBatch{states: []string{JobRunning, JobRunning, JobRunning}}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()

	dropped := false
	_, err := New(srv.URL).WaitLong(context.Background(), "j1", time.Millisecond,
		func(context.Context) (bool, error) { dropped = !dropped; return dropped, nil })
	if !errors.Is(err, ErrJobCancelled) {
		t.Fatalf("%v", err)
	}
	if fake.cancels != 1 {
		t.Fatalf("cancels %d", fake.cancels)
	}
}

// MET-JOB-05: the wait is bounded by the context of the caller, not by a timeout of the HTTP client.
func TestWaitRespectsTheContext(t *testing.T) {
	fake := &fakeBatch{running: true}
	srv := httptest.NewServer(fake.handler(t))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := New(srv.URL).WaitLong(ctx, "j1", time.Millisecond, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v", err)
	}
}

// MET-JOB-06: cancelling a job that the recogniser does not know is not an error.
func TestCancelUnknownJobIsFine(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	if err := New(srv.URL).CancelJob(context.Background(), "j1"); err != nil {
		t.Fatal(err)
	}
}

// A long call must not be cut by a client of its own: the worker submits the audio of a meeting and polls
// it, and MEETING_ASR_TIMEOUT bounds the whole job (R3).
func TestTheLongClientHasNoTimeout(t *testing.T) {
	c := New("http://asr-batch.nabu.svc:9000")
	if c.long.Timeout != 0 {
		t.Fatalf("the long client has a timeout of %s, want none", c.long.Timeout)
	}
}
