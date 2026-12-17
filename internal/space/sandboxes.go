package space

// The test cases named in this file are also of FTR.NAB.CMN-0001.

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/GreenOnGrey/nabu-core/internal/egress"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/k8s"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
	"github.com/GreenOnGrey/nabu-core/internal/proxies"
	"github.com/GreenOnGrey/nabu-core/internal/sandboxprofile"
)

// SandboxRoot is the working directory of a sandbox: the commands and the
// agent see the files of the space there.
const SandboxRoot = "/work"

// sandboxTmpBytes is the size of /tmp of a sandbox: the caches of Go, npm and
// uv live there, outside the repository of the working copy (FTR.HMR.CMN-0007
// tech decision 25, FTR.HMR.DEV-0004 R21).
const sandboxTmpBytes int64 = 2 << 30

// SandboxConfig configures sandbox pods (tech §7).
type SandboxConfig struct {
	Namespace   string
	Image       string
	CPU, Memory string
	Quota       int64
	IdleTimeout time.Duration
	// RelayURL is the WebSocket of the relay inside the cluster; APIURL the
	// internal API for file sync.
	RelayURL, APIURL string
	Exclude          []string
	TokenTTL         time.Duration
	// FTR.NAB.CMN-0008: the image of the init container with the nabu binary
	// and the imagePullSecrets of sandboxes (built-in and custom registries).
	InitImage   string
	PullSecrets []string
	// EgressURL is the gateway sandboxes with proxies go out through
	// (FTR.HMR.CMN-0007); "" — off.
	EgressURL string
}

// Sandboxes starts personal sandboxes on demand and puts them to sleep after
// idle (R7: the space sleeps when idle and comes up on access).
type Sandboxes struct {
	Pool   *pgxpool.Pool
	K8s    *k8s.Client
	Space  *Service
	Events events.Publisher
	Cfg    SandboxConfig
	// Profiles chooses the image of a sandbox (FTR.NAB.CMN-0008 R6); nil —
	// the single image of Cfg.Image.
	Profiles *sandboxprofile.Service
	// Proxies resolves the proxies of sandboxes (FTR.HMR.CMN-0007); nil — none.
	Proxies *proxies.Service
}

// profile is the profile a sandbox of the target starts from.
func (m *Sandboxes) profile(ctx context.Context, t sandboxprofile.Target) (sandboxprofile.Profile, error) {
	if m.Profiles == nil {
		return sandboxprofile.Profile{Name: "base", Kind: sandboxprofile.KindBuiltin, Image: m.Cfg.Image, Legacy: true}, nil
	}
	if t.Kind == "" {
		k, err := m.Profiles.KindOf(ctx, t.UserID)
		if err != nil {
			return sandboxprofile.Profile{}, err
		}
		t.Kind = k
	}
	return m.Profiles.Resolve(ctx, t)
}

// PodName is the pod of a user's sandbox.
func PodName(uid uuid.UUID) string {
	return "sandbox-" + strings.ReplaceAll(uid.String(), "-", "")[:20]
}

// Ensure starts the sandbox of a user unless it runs or starts (the agent
// calls the space through the relay, which waits for the connection).
func (m *Sandboxes) Ensure(ctx context.Context, uid uuid.UUID) error {
	if m == nil || m.K8s == nil {
		return nil
	}
	if _, err := m.Space.Info(ctx, uid); err != nil { // ensures the row
		return err
	}
	prof, err := m.profile(ctx, sandboxprofile.Target{UserID: uid})
	if err != nil {
		return err
	}
	ps, err := m.personalProxies(ctx, uid)
	if err != nil {
		return err
	}
	tag, err := m.Pool.Exec(ctx, `UPDATE spaces SET state = 'starting', pod = $2, profile = $3, state_changed_at = now(), last_activity_at = now()
		WHERE user_id = $1 AND state IN ('sleeping','stopping')`, uid, PodName(uid), prof.Name)
	if err != nil {
		return err
	}
	_, _ = m.Pool.Exec(ctx, `UPDATE spaces SET last_activity_at = now() WHERE user_id = $1`, uid)
	if tag.RowsAffected() == 0 {
		return nil
	}
	m.publish(ctx, uid)
	// A previous pod may still be terminating; it goes away before the new one starts.
	if p, err := m.K8s.GetPod(ctx, m.Cfg.Namespace, PodName(uid)); err == nil && p != nil {
		_ = m.K8s.DeletePod(ctx, m.Cfg.Namespace, PodName(uid), 0)
		for i := 0; i < 30; i++ {
			if p, _ := m.K8s.GetPod(ctx, m.Cfg.Namespace, PodName(uid)); p == nil {
				break
			}
			time.Sleep(time.Second)
		}
	}
	man := m.manifest(uid, prof)
	ps.apply(man)
	// the workspace of a user is stable: the reason of its previous start is not this one
	m.clearStartError(ctx, WorkspaceID(uid))
	err = m.K8s.CreatePod(ctx, m.Cfg.Namespace, man)
	if err != nil && !k8s.Conflict(err) {
		_, _ = m.Pool.Exec(ctx, `UPDATE spaces SET state = 'sleeping', pod = NULL, state_changed_at = now() WHERE user_id = $1`, uid)
		m.publish(ctx, uid)
		return err
	}
	slog.InfoContext(ctx, "sandbox starting", "user_id", uid)
	return nil
}

// personalProxies are the proxies of the personal or group sandbox of a
// user (FTR.HMR.CMN-0007 R24).
func (m *Sandboxes) personalProxies(ctx context.Context, uid uuid.UUID) (proxySetup, error) {
	if m.Profiles == nil || m.Proxies == nil {
		return proxySetup{}, nil
	}
	kind, err := m.Profiles.KindOf(ctx, uid)
	if err != nil {
		return proxySetup{}, err
	}
	names, err := m.Profiles.AssignedProxies(ctx, kind)
	if err != nil {
		return proxySetup{}, err
	}
	rs, err := m.resolveProxies(ctx, names)
	if err != nil {
		return proxySetup{}, err
	}
	return m.setup(rs, func(names []string) string {
		return egress.WorkspaceToken(m.Space.Signer, WorkspaceID(uid), names, m.Cfg.TokenTTL)
	}), nil
}

// ProxyNote describes the proxies of the personal or group sandbox of a user
// for the agent (R20); "" without sandboxes or when they cannot be read.
func (m *Sandboxes) ProxyNote(ctx context.Context, uid uuid.UUID) string {
	if m == nil {
		return ""
	}
	ps, err := m.personalProxies(ctx, uid)
	if err != nil {
		slog.WarnContext(ctx, "sandbox proxies for the note", "user", uid, "err", err)
		return ""
	}
	return " " + ProxyNote(ps.resolved)
}

func (m *Sandboxes) publish(ctx context.Context, uid uuid.UUID) {
	if m.Space != nil {
		m.Space.changed(ctx, uid)
	}
}

// manifest is the pod of a sandbox: non-root, read-only root, no service
// account token, a size-limited emptyDir for the working copy, no S3
// credentials — only its own token (SPC-04). The image is the profile's; the
// nabu binary comes from the init container, so any Linux image with bash
// runs (FTR.NAB.CMN-0008 tech §5.3).
func (m *Sandboxes) manifest(uid uuid.UUID, p sandboxprofile.Profile) map[string]any {
	work := m.Cfg.Quota + (1 << 30)
	env := []map[string]any{
		{"name": "NABU_SANDBOX_USER", "value": uid.String()},
		{"name": "NABU_SANDBOX_TOKEN", "value": m.Space.SandboxToken(uid, m.Cfg.TokenTTL)},
		{"name": "NABU_WORKSPACE_TOKEN", "value": m.Space.WorkspaceToken(uid, m.Cfg.TokenTTL)},
		{"name": "NABU_RELAY_URL", "value": m.Cfg.RelayURL},
		{"name": "NABU_API_INTERNAL_URL", "value": m.Cfg.APIURL},
		{"name": "NABU_SANDBOX_EXCLUDE", "value": strings.Join(m.Cfg.Exclude, ",")},
		{"name": "HOME", "value": "/work"},
		{"name": "NABU_SANDBOX_PROFILE", "value": p.Name},
	}
	secrets := m.Cfg.PullSecrets
	if len(secrets) == 0 {
		secrets = []string{"ghcr-pull"}
	}
	c := map[string]any{
		"name": "sandbox", "image": p.Image, "args": []string{"sandbox"}, "env": env, "workingDir": SandboxRoot,
		"resources": map[string]any{
			"requests": map[string]string{"cpu": "50m", "memory": "64Mi"},
			"limits":   map[string]string{"cpu": m.Cfg.CPU, "memory": m.Cfg.Memory, "ephemeral-storage": formatBytes(work + sandboxTmpBytes)},
		},
		"securityContext": sandboxprofile.ContainerSecurity(),
		"volumeMounts":    []map[string]any{{"name": "work", "mountPath": "/work"}, {"name": "tmp", "mountPath": "/tmp"}},
	}
	spec := map[string]any{
		"automountServiceAccountToken":  false,
		"restartPolicy":                 "Always",
		"terminationGracePeriodSeconds": 90,
		"imagePullSecrets":              sandboxprofile.PullSecrets(secrets),
		"securityContext":               sandboxprofile.PodSecurity(),
		"containers":                    []map[string]any{c},
		"volumes": []map[string]any{
			{"name": "work", "emptyDir": map[string]any{"sizeLimit": formatBytes(work)}},
			{"name": "tmp", "emptyDir": map[string]any{"sizeLimit": formatBytes(sandboxTmpBytes)}},
		},
	}
	if !p.Legacy {
		c["command"] = []string{sandboxprofile.NabuDir + "/bin/nabu"}
		c["volumeMounts"] = append(c["volumeMounts"].([]map[string]any), sandboxprofile.NabuMount())
		spec["volumes"] = append(spec["volumes"].([]map[string]any), sandboxprofile.NabuVolume())
		spec["initContainers"] = []map[string]any{sandboxprofile.InitContainer(m.Cfg.InitImage, []string{"sandbox-init"}, []map[string]any{
			{"name": "NABU_SANDBOX_PROFILE", "value": p.Name},
			{"name": "NABU_SANDBOX_TOKEN", "value": m.Space.SandboxToken(uid, m.Cfg.TokenTTL)},
			{"name": "NABU_API_INTERNAL_URL", "value": m.Cfg.APIURL},
		})}
	}
	return map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": PodName(uid), "namespace": m.Cfg.Namespace,
			"labels": map[string]string{"app.kubernetes.io/name": "nabu", "app.kubernetes.io/component": "sandbox",
				"nabu.io/user": uid.String(), "nabu.io/profile": p.Name},
			"annotations": map[string]string{"nabu.io/image": p.Image}},
		"spec": spec,
	}
}

func formatBytes(n int64) string { return itoa(n/(1<<20)) + "Mi" }

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// Reap puts idle sandboxes to sleep and repairs states (every minute).
func (m *Sandboxes) Reap(ctx context.Context) {
	if m == nil || m.K8s == nil {
		return
	}
	rows, err := m.Pool.Query(ctx, `SELECT user_id FROM spaces WHERE state IN ('running','starting')
		AND (last_activity_at IS NULL OR last_activity_at < now() - make_interval(secs => $1))`, m.Cfg.IdleTimeout.Seconds())
	if err != nil {
		slog.Error("sandbox reaper", "err", err)
		return
	}
	var idle []uuid.UUID
	for rows.Next() {
		var u uuid.UUID
		if rows.Scan(&u) == nil {
			idle = append(idle, u)
		}
	}
	rows.Close()
	for _, uid := range idle {
		_, _ = m.Pool.Exec(ctx, `UPDATE spaces SET state = 'stopping', state_changed_at = now() WHERE user_id = $1`, uid)
		if err := m.K8s.DeletePod(ctx, m.Cfg.Namespace, PodName(uid), 90); err != nil {
			slog.Warn("sandbox stop", "user_id", uid, "err", err)
			continue
		}
		slog.Info("sandbox idle, stopping", "user_id", uid)
		m.publish(ctx, uid)
	}
	// stopping → sleeping once the pod is gone; a start that failed (an image that
	// does not pull, a crashing container — at once; anything else after 5
	// minutes) → sleeping, retry later (FTR.NAB.CMN-0008 tech §7.10).
	rows, err = m.Pool.Query(ctx, `SELECT user_id, state, state_changed_at < now() - interval '5 minutes' FROM spaces
		WHERE state IN ('stopping', 'starting')`)
	if err != nil {
		return
	}
	type st struct {
		uid   uuid.UUID
		state string
		stale bool
	}
	var list []st
	for rows.Next() {
		var s st
		if rows.Scan(&s.uid, &s.state, &s.stale) == nil {
			list = append(list, s)
		}
	}
	rows.Close()
	for _, s := range list {
		p, err := m.K8s.GetPod(ctx, m.Cfg.Namespace, PodName(s.uid))
		if err != nil {
			continue
		}
		if s.state == "starting" && p != nil {
			reason := startFailure(p)
			if reason == "" && !s.stale {
				continue
			}
			if reason == "" {
				reason = StartTimeout
			}
			prof, kind := p.Metadata.Labels["nabu.io/profile"], sandboxprofile.KindBuiltin
			if m.Profiles != nil && prof != "" {
				_ = m.Pool.QueryRow(ctx, `SELECT kind FROM sandbox_profiles WHERE name = $1`, prof).Scan(&kind)
			}
			detail := podDetail(p)
			metrics.SandboxStartFailures.WithLabelValues(prof, kind, reason).Inc()
			m.RecordStartError(ctx, "", s.uid, reason, detail)
			slog.ErrorContext(ctx, "sandbox did not start", "user_id", s.uid, "reason", reason, "detail", detail)
			_ = m.K8s.DeletePod(ctx, m.Cfg.Namespace, PodName(s.uid), 0)
		} else if p != nil || (s.state == "starting" && !s.stale) {
			continue
		}
		_, _ = m.Pool.Exec(ctx, `UPDATE spaces SET state = 'sleeping', pod = NULL, state_changed_at = now() WHERE user_id = $1 AND state = $2`, s.uid, s.state)
		m.publish(ctx, s.uid)
	}
	m.restartOnNewImage(ctx)
	var n int
	_ = m.Pool.QueryRow(ctx, `SELECT count(*) FROM spaces WHERE state <> 'sleeping'`).Scan(&n)
	metrics.Sandboxes.Set(float64(n))
}

// The reasons a workspace does not reach the relay (FTR.NAB.CMN-0008 R20, tech §7.10).
const (
	StartImagePull = "pull"        // the image does not pull
	StartCrash     = "crash"       // the container failed
	StartPodGone   = "pod_gone"    // the pod is gone
	StartFetchCopy = "fetch_files" // the working copy of the run could not be fetched
	StartTimeout   = "timeout"     // the relay was not reached in the wait
)

// knownStartReason reports a reason of the set: a sandbox names one of them.
func knownStartReason(reason string) bool {
	switch reason {
	case StartImagePull, StartCrash, StartPodGone, StartFetchCopy, StartTimeout:
		return true
	}
	return false
}

// SandboxStartError is a workspace that did not reach the relay: the reason names
// the step that failed, so a run says what happened instead of calling a
// workspace that is not there (FTR.NAB.CMN-0008 R20, tech §7.10).
type SandboxStartError struct {
	Workspace string
	Reason    string
	Detail    string
}

func (e *SandboxStartError) Error() string {
	return "the workspace did not start: " + reasonText(e.Reason) + detailSuffix(e.Detail)
}

// reasonText is the reason of a failed start for the answer of a run.
func reasonText(reason string) string {
	switch reason {
	case StartImagePull:
		return "its image does not pull"
	case StartCrash:
		return "its container failed"
	case StartPodGone:
		return "its pod is gone"
	case StartFetchCopy:
		return "its working copy could not be fetched"
	case StartTimeout:
		return "it did not connect to the relay in " + startWait.String()
	}
	return reason
}

func detailSuffix(detail string) string {
	if detail == "" {
		return ""
	}
	return " (" + detail + ")"
}

// The wait of a temporary sandbox for the relay: longer than the wait of a call,
// because a cold pull of the image is not a failure (R20).
const (
	startWait = 120 * time.Second
	startPoll = 300 * time.Millisecond
)

// startFailure is why a starting pod will not come up by itself: "pull" — the
// image does not pull, "crash" — the container fails; "" — it may still start.
func startFailure(p *k8s.Pod) string {
	for _, st := range append(append([]k8s.ContainerStatus{}, p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...) {
		switch st.Waiting() {
		case "ErrImagePull", "ImagePullBackOff", "InvalidImageName":
			return StartImagePull
		case "CrashLoopBackOff", "CreateContainerError", "RunContainerError":
			return StartCrash
		}
	}
	return ""
}

// restartOnNewImage stops running sandboxes idle for a minute whose profile
// now has another image; the next access starts them on it (R8). The
// heartbeat of a running command keeps last_activity_at fresh.
func (m *Sandboxes) restartOnNewImage(ctx context.Context) {
	if m.Profiles == nil {
		return
	}
	rows, err := m.Pool.Query(ctx, `SELECT user_id FROM spaces WHERE state = 'running' AND last_activity_at < now() - interval '1 minute'`)
	if err != nil {
		return
	}
	var idle []uuid.UUID
	for rows.Next() {
		var u uuid.UUID
		if rows.Scan(&u) == nil {
			idle = append(idle, u)
		}
	}
	rows.Close()
	for _, uid := range idle {
		p, err := m.profile(ctx, sandboxprofile.Target{UserID: uid})
		if err != nil {
			continue
		}
		pod, err := m.K8s.GetPod(ctx, m.Cfg.Namespace, PodName(uid))
		if err != nil || pod == nil {
			continue
		}
		sameImage := pod.Metadata.Annotations["nabu.io/image"] == p.Image ||
			(pod.Metadata.Annotations["nabu.io/image"] == "" && p.Legacy && pod.Image() == p.Image)
		// FTR.HMR.CMN-0007 R24: other proxies restart the sandbox like another image.
		ps, err := m.personalProxies(ctx, uid)
		if err != nil {
			continue
		}
		if sameImage && pod.Metadata.Annotations[AnnotationProxies] == ps.hash {
			continue
		}
		_, _ = m.Pool.Exec(ctx, `UPDATE spaces SET state = 'stopping', state_changed_at = now() WHERE user_id = $1 AND state = 'running'`, uid)
		if err := m.K8s.DeletePod(ctx, m.Cfg.Namespace, PodName(uid), 90); err != nil {
			continue
		}
		metrics.SandboxImageRestarts.WithLabelValues(p.Name).Inc()
		slog.Info("sandbox restarts on a new image", "user_id", uid, "profile", p.Name)
		m.publish(ctx, uid)
	}
}

// Stop deletes the sandbox of a user (archiving, FTR.NAB.CMN-0002 R18); the
// pod syncs the files to S3 within the grace period like an idle stop.
func (m *Sandboxes) Stop(ctx context.Context, uid uuid.UUID) error {
	if m == nil || m.K8s == nil {
		return nil
	}
	_, _ = m.Pool.Exec(ctx, `UPDATE spaces SET state = 'stopping', state_changed_at = now() WHERE user_id = $1 AND state <> 'sleeping'`, uid)
	if err := m.K8s.DeletePod(ctx, m.Cfg.Namespace, PodName(uid), 90); err != nil {
		return err
	}
	m.publish(ctx, uid)
	return nil
}

// Run reaps until ctx ends.
func (m *Sandboxes) Run(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.Reap(ctx)
		}
	}
}

// StartEphemeral starts a temporary sandbox of a service agent run
// (workspace "nabu", arch §4.3): no files are restored or kept. profile is
// the agent's workspaceProfile, "" — the default of the stand
// (FTR.NAB.CMN-0008 R6).
// Ephemeral are the options of a run's temporary sandbox (FTR.HMR.CMN-0007):
// whether it unpacks the working copy of the run, the proxies of the agent
// and how long the egress token lives.
type Ephemeral struct {
	Files    bool
	Proxies  []string
	TokenTTL time.Duration
}

// EphemeralStarted is a started temporary sandbox: its proxies and the secret
// values in its environment, which the events of the run must not show
// (FTR.HMR.DEV-0004 R10).
type EphemeralStarted struct {
	Proxies []proxies.Resolved
	Secrets []string
}

func (m *Sandboxes) StartEphemeral(ctx context.Context, workspaceID, runID, profile string, opts Ephemeral) (EphemeralStarted, error) {
	name := ephemeralPod(workspaceID)
	prof, err := m.profile(ctx, sandboxprofile.Target{Kind: sandboxprofile.TargetService, Profile: profile})
	if err != nil {
		return EphemeralStarted{}, err
	}
	rs, err := m.resolveProxies(ctx, opts.Proxies)
	if err != nil {
		return EphemeralStarted{}, err
	}
	out := EphemeralStarted{Proxies: rs}
	man := m.manifest(uuid.Nil, prof)
	runToken := ""
	if m.Space != nil && m.Space.Signer != nil {
		runToken = sandboxprofile.RunToken(m.Space.Signer, runID, m.Cfg.TokenTTL)
	}
	meta := man["metadata"].(map[string]any)
	meta["name"] = name
	meta["labels"] = map[string]string{"app.kubernetes.io/name": "nabu", "app.kubernetes.io/component": "runbox", "nabu.io/profile": prof.Name}
	spec := man["spec"].(map[string]any)
	spec["restartPolicy"] = "Never"
	c := spec["containers"].([]map[string]any)[0]
	wsToken := m.Space.Signer.Issue(jwt.Claims{Audience: jwt.AudWorkspace, Workspace: workspaceID, Kind: "sandbox"}, m.Cfg.TokenTTL)
	out.Secrets = append(out.Secrets, wsToken, runToken)
	for _, r := range rs {
		out.Secrets = append(out.Secrets, r.Secrets...)
	}
	c["env"] = []map[string]any{
		{"name": "NABU_SANDBOX_EPHEMERAL", "value": "1"},
		{"name": "NABU_SANDBOX_WORKSPACE", "value": workspaceID},
		{"name": "NABU_WORKSPACE_TOKEN", "value": wsToken},
		{"name": "NABU_RELAY_URL", "value": m.Cfg.RelayURL},
		{"name": "NABU_API_INTERNAL_URL", "value": m.Cfg.APIURL},
		{"name": "NABU_SANDBOX_RUN_TOKEN", "value": runToken},
		{"name": "NABU_SANDBOX_PROFILE", "value": prof.Name},
		{"name": "NABU_SANDBOX_RUN", "value": runID},
		{"name": "HOME", "value": "/work"},
	}
	if opts.Files {
		c["env"] = append(c["env"].([]map[string]any), map[string]any{"name": "NABU_SANDBOX_FILES", "value": "1"})
	}
	if inits, ok := spec["initContainers"].([]map[string]any); ok {
		inits[0]["env"] = []map[string]any{
			{"name": "NABU_SANDBOX_PROFILE", "value": prof.Name},
			{"name": "NABU_SANDBOX_RUN_TOKEN", "value": runToken},
			{"name": "NABU_API_INTERNAL_URL", "value": m.Cfg.APIURL},
		}
	}
	m.setup(rs, func(names []string) string {
		t := egress.RunToken(m.Space.Signer, runID, names, opts.TokenTTL)
		out.Secrets = append(out.Secrets, t)
		return t
	}).apply(man)
	// the reason of an earlier start is not about this one: a pod that fails in a
	// moment reports its own, and the clear must not wipe it
	m.clearStartError(ctx, workspaceID)
	if err := m.K8s.CreatePod(ctx, m.Cfg.Namespace, man); err != nil && !k8s.Conflict(err) {
		return EphemeralStarted{}, err
	}
	if err := m.waitStart(ctx, name, workspaceID, prof); err != nil {
		// the pod goes even when the context of the wait is gone, else it stays for good
		m.StopEphemeral(context.WithoutCancel(ctx), workspaceID)
		return EphemeralStarted{}, err
	}
	return out, nil
}

// waitStart waits until the workspace reaches the relay. A pod that failed, or a
// reason the sandbox itself reported before it exited, ends the wait at once: a
// run must not spend its turn on calls of a workspace that is not there
// (FTR.NAB.CMN-0008 R20).
func (m *Sandboxes) waitStart(ctx context.Context, pod, workspaceID string, prof sandboxprofile.Profile) error {
	started, deadline, seen := time.Now(), time.Now().Add(startWait), false
	for i := 1; ; i++ {
		if m.connected(ctx, workspaceID) {
			metrics.SandboxStartSeconds.WithLabelValues(prof.Name, prof.Kind, "runbox").Observe(time.Since(started).Seconds())
			m.clearStartError(ctx, workspaceID)
			return nil
		}
		if reason, detail, ok := m.startError(ctx, workspaceID); ok {
			return m.failStart(ctx, workspaceID, prof, reason, detail)
		}
		// the pod is read less often than the connection: a start takes seconds, and a
		// pod the API has not shown yet is not a pod that is gone
		if i%5 == 0 {
			p, err := m.K8s.GetPod(ctx, m.Cfg.Namespace, pod)
			switch {
			case err == nil && p == nil && seen:
				return m.failStart(ctx, workspaceID, prof, StartPodGone, "the pod of the run is gone")
			case err == nil && p != nil:
				seen = true
				if reason := startFailure(p); reason != "" {
					return m.failStart(ctx, workspaceID, prof, reason, podDetail(p))
				}
				if p.Status.Phase == "Failed" {
					return m.failStart(ctx, workspaceID, prof, StartCrash, podDetail(p))
				}
			}
		}
		if time.Now().After(deadline) {
			return m.failStart(ctx, workspaceID, prof, StartTimeout, m.podDetailOf(ctx, pod))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(startPoll):
		}
	}
}

// podDetailOf is the last state of the pod, when it can be read: the wait says
// what the pod was doing when the time ran out.
func (m *Sandboxes) podDetailOf(ctx context.Context, pod string) string {
	p, err := m.K8s.GetPod(ctx, m.Cfg.Namespace, pod)
	if err != nil || p == nil {
		return ""
	}
	return podDetail(p)
}

// podDetail is the last word of the pod about itself: its phase and the state of
// its containers, clipped for the answer of a run.
func podDetail(p *k8s.Pod) string {
	var parts []string
	if p.Status.Phase != "" && p.Status.Phase != "Pending" && p.Status.Phase != "Running" {
		parts = append(parts, "phase "+p.Status.Phase)
	}
	statuses := append(append([]k8s.ContainerStatus{}, p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...)
	for _, st := range statuses {
		switch {
		case st.Waiting() != "":
			parts = append(parts, st.Name+" "+st.Waiting())
		default:
			if code, ok := st.Exited(); ok && code != 0 {
				parts = append(parts, st.Name+" exit "+strconv.Itoa(code))
			}
		}
	}
	return clipDetail(strings.Join(parts, ", "))
}

// clipDetail keeps the detail of a failed start short: it reaches an answer and a log line.
func clipDetail(s string) string {
	if r := []rune(s); len(r) > 200 {
		return string(r[:200]) + "…"
	}
	return s
}

// connected reports a workspace that reached the relay.
func (m *Sandboxes) connected(ctx context.Context, workspaceID string) bool {
	var ok bool
	_ = m.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM workspace_connections WHERE workspace_id = $1)`, workspaceID).Scan(&ok)
	return ok
}

// startError is the reason a sandbox reported for itself before it exited.
func (m *Sandboxes) startError(ctx context.Context, workspaceID string) (reason, detail string, ok bool) {
	err := m.Pool.QueryRow(ctx, `SELECT reason, detail FROM sandbox_start_errors WHERE workspace_id = $1`, workspaceID).Scan(&reason, &detail)
	if err != nil && !postgres.IsNoRows(err) {
		slog.WarnContext(ctx, "sandbox start: the reason was not read", "workspace", workspaceID, "err", err)
	}
	return reason, detail, err == nil
}

// RunWorkspaceID is the workspace of a run: a temporary sandbox.
func RunWorkspaceID(run string) string { return "run-" + run }

// RecordStartError keeps the reason of a sandbox that did not come up: the signal
// of the sandbox (a run or a user) and the reaper of a personal space call it. A
// reason outside the set is not kept: nobody would know what it means.
func (m *Sandboxes) RecordStartError(ctx context.Context, runID string, uid uuid.UUID, reason, detail string) {
	workspace := WorkspaceID(uid)
	if runID != "" {
		workspace = RunWorkspaceID(runID)
	} else if uid == uuid.Nil {
		return
	}
	if !knownStartReason(reason) {
		slog.WarnContext(ctx, "sandbox start: unknown reason", "workspace", workspace, "reason", reason)
		return
	}
	if _, err := m.Pool.Exec(ctx, `INSERT INTO sandbox_start_errors (workspace_id, reason, detail) VALUES ($1,$2,$3)
		ON CONFLICT (workspace_id) DO UPDATE SET reason = EXCLUDED.reason, detail = EXCLUDED.detail, created_at = now()`,
		workspace, reason, clipDetail(detail)); err != nil {
		slog.WarnContext(ctx, "sandbox start: the reason was not kept", "workspace", workspace, "err", err)
	}
}

// recordStartError keeps the reason by the workspace id the caller already has.
func (m *Sandboxes) recordStartError(ctx context.Context, workspaceID, reason, detail string) {
	if _, err := m.Pool.Exec(ctx, `INSERT INTO sandbox_start_errors (workspace_id, reason, detail) VALUES ($1,$2,$3)
		ON CONFLICT (workspace_id) DO UPDATE SET reason = EXCLUDED.reason, detail = EXCLUDED.detail, created_at = now()`,
		workspaceID, reason, clipDetail(detail)); err != nil {
		slog.WarnContext(ctx, "sandbox start: the reason was not kept", "workspace", workspaceID, "err", err)
	}
}

func (m *Sandboxes) clearStartError(ctx context.Context, workspaceID string) {
	if _, err := m.Pool.Exec(ctx, `DELETE FROM sandbox_start_errors WHERE workspace_id = $1`, workspaceID); err != nil {
		slog.WarnContext(ctx, "sandbox start: the reason was not cleared", "workspace", workspaceID, "err", err)
	}
}

// failStart records the reason, counts it and answers the run.
func (m *Sandboxes) failStart(ctx context.Context, workspaceID string, prof sandboxprofile.Profile, reason, detail string) error {
	m.recordStartError(ctx, workspaceID, reason, detail)
	metrics.SandboxStartFailures.WithLabelValues(prof.Name, prof.Kind, reason).Inc()
	slog.ErrorContext(ctx, "sandbox did not start", "workspace", workspaceID, "pod", ephemeralPod(workspaceID),
		"reason", reason, "detail", detail)
	return &SandboxStartError{Workspace: workspaceID, Reason: reason, Detail: clipDetail(detail)}
}

// StopEphemeral deletes a temporary sandbox.
func (m *Sandboxes) StopEphemeral(ctx context.Context, workspaceID string) {
	_ = m.K8s.DeletePod(ctx, m.Cfg.Namespace, ephemeralPod(workspaceID), 5)
}

func ephemeralPod(workspaceID string) string {
	id := strings.ReplaceAll(strings.TrimPrefix(workspaceID, "run-"), "-", "")
	if len(id) > 20 {
		id = id[:20]
	}
	return "runbox-" + id
}
