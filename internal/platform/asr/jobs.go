package asr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"time"
)

// Job is the recognition of one meeting on the batch lane (FTR.NAB.MEM-0003 tech §2): the worker submits
// the audio, then asks how the recognition is going instead of holding a request for an hour.
type Job struct {
	ID          string      `json:"id"`
	State       string      `json:"state"`
	Language    string      `json:"language"`
	SubmittedAt time.Time   `json:"submitted_at"`
	StartedAt   *time.Time  `json:"started_at,omitempty"`
	FinishedAt  *time.Time  `json:"finished_at,omitempty"`
	Result      *Transcript `json:"result,omitempty"`
	Error       *JobError   `json:"error,omitempty"`
}

// JobError is why a job failed: a code of the contract and a message that never carries the text.
type JobError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// The states of a job: the first two mean the recognition is still ahead, the rest are final.
const (
	JobQueued    = "queued"
	JobRunning   = "running"
	JobDone      = "done"
	JobFailed    = "failed"
	JobCancelled = "cancelled"
)

// ErrJobUnknown is the answer of a recogniser that does not know the job: it restarted and lost the state
// of a lane without object storage. The caller submits the recording again with the same idempotency key.
var ErrJobUnknown = errors.New("asr: the job is unknown")

// ErrJobCancelled is a job the caller dropped while the model was reading: no transcript, no error.
var ErrJobCancelled = errors.New("asr: the job is cancelled")

// SubmitLong sends a meeting and answers the job that will read it (FTR.NAB.MEM-0003 R3): the audio is
// streamed as it is read, and the idempotency key ties a repeated submission to the same job, so a retry
// after a restart of the worker does not recognise the recording twice.
func (c *Client) SubmitLong(ctx context.Context, audio io.Reader, filename, language, key string) (*Job, error) {
	if c.url == "" {
		return nil, fmt.Errorf("asr: ASR_BATCH_URL is not configured")
	}
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		fw, err := mw.CreateFormFile("audio_file", filename)
		if err == nil {
			_, err = io.Copy(fw, audio)
		}
		if cerr := mw.Close(); err == nil {
			err = cerr
		}
		_ = pw.CloseWithError(err)
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+"/jobs?"+query(language), pr)
	if err != nil {
		_ = pr.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := c.long.Do(req)
	if err != nil {
		return nil, fmt.Errorf("asr: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return nil, fmt.Errorf("asr: %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var job Job
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&job); err != nil {
		return nil, fmt.Errorf("asr: %w", err)
	}
	return &job, nil
}

// JobState asks how a submitted recording is going (FTR.NAB.MEM-0003 tech §2). A recogniser that does not
// know the job answers ErrJobUnknown.
func (c *Client) JobState(ctx context.Context, id string) (*Job, error) {
	if c.url == "" {
		return nil, fmt.Errorf("asr: ASR_BATCH_URL is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url+"/jobs/"+id, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.long.Do(req)
	if err != nil {
		return nil, fmt.Errorf("asr: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrJobUnknown
	}
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return nil, fmt.Errorf("asr: %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var job Job
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(&job); err != nil {
		return nil, fmt.Errorf("asr: %w", err)
	}
	return &job, nil
}

// CancelJob drops a recognition (FTR.NAB.MEM-0003 tech §2): a queued one never starts, a running one loses
// its result, so the lane is free for the next meeting. A recogniser that does not know the job has nothing
// to cancel, and that is not an error.
func (c *Client) CancelJob(ctx context.Context, id string) error {
	if c.url == "" {
		return fmt.Errorf("asr: ASR_BATCH_URL is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.url+"/jobs/"+id, nil)
	if err != nil {
		return err
	}
	resp, err := c.long.Do(req)
	if err != nil {
		return fmt.Errorf("asr: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusNotFound {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return fmt.Errorf("asr: %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	return nil
}

// WaitLong polls a job until it is done (FTR.NAB.MEM-0003 tech §2). `poll` is the pause between two
// questions; `cancelled` is asked on every round — the user may drop the meeting while the model reads —
// and the transcription dies with the meeting. The caller bounds the wait with ctx.
func (c *Client) WaitLong(ctx context.Context, id string, poll time.Duration, cancelled func(context.Context) (bool, error)) (*Transcript, error) {
	if poll <= 0 {
		poll = 5 * time.Second
	}
	for {
		if cancelled != nil {
			drop, err := cancelled(ctx)
			if err != nil {
				return nil, err
			}
			if drop {
				_ = c.CancelJob(ctx, id)
				return nil, ErrJobCancelled
			}
		}
		job, err := c.JobState(ctx, id)
		if err != nil {
			return nil, err
		}
		switch job.State {
		case JobDone:
			if job.Result == nil {
				return nil, fmt.Errorf("asr: the job %s is done without a transcript", id)
			}
			return job.Result, nil
		case JobFailed:
			if job.Error == nil {
				return nil, fmt.Errorf("asr: the job %s failed without a reason", id)
			}
			return nil, fmt.Errorf("asr: %s: %s", job.Error.Code, job.Error.Message)
		case JobCancelled:
			return nil, ErrJobCancelled
		case JobQueued, JobRunning:
		default:
			return nil, fmt.Errorf("asr: the job %s is in an unknown state %q", id, job.State)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(poll):
		}
	}
}
