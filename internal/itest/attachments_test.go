//go:build integration

package itest

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/space"
)

// SPC-09 (FTR.NAB.CMN-0001): an attachment of a message reaches the space and the prompt
// names it. Without a running sandbox the space is the only copy, so the turn does not
// wait and the prompt offers no wait.
func TestAttachmentInPrompt(t *testing.T) {
	ctx := context.Background()
	r := newChatRig(t)
	uid := newUser(t, "att-"+uuid.NewString()[:6]+"@x.org")
	// the space of the message is served by the rig: the attachment lands in it
	sp := &space.Service{Pool: pool, S3: r.s3, Events: r.ev, Enabled: true}
	r.eng.Space = sp
	r.eng.Files = &space.Snapshots{Space: sp}
	const name = "All Metrics Table (10).xlsx"
	const path = "attachments/" + name
	att, err := r.api.Attachments().Store(ctx, uid, name, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", strings.NewReader("xlsx"), 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.api.Post(ctx, uid, nil, "посчитай", domain.ChannelWeb, nil, []uuid.UUID{att}, nil); err != nil {
		t.Fatal(err)
	}
	r.drain()

	p := r.op.last()
	if !strings.Contains(p.Text, "it is in your space at "+path) {
		t.Fatalf("the prompt does not name the attachment: %q", p.Text)
	}
	if strings.Contains(p.Text, "space_wait") {
		t.Fatalf("a turn without a sandbox waited for a file: %q", p.Text)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM space_files WHERE user_id = $1 AND path = $2`, uid, path).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("the attachment is not in the space: %d rows", n)
	}
}
