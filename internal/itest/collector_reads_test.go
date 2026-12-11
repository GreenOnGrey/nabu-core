//go:build integration

package itest

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"

	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/collect"
	"github.com/GreenOnGrey/nabu-core/internal/comm"
	"github.com/GreenOnGrey/nabu-core/internal/platform/crypto"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
)

// CMT-25 (FTR.NAB.CMN-0003 decision 66): what a run has read is part of its work. A thread
// the answer named is read without a refusal, a thread the run has not read stays refused,
// and the basis message of a commitment may come from the read — the refusal of «the basis
// message is not in the batch» was the largest group of the audit.
func TestCollectorReadKeys(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	signer := jwt.NewSigner("https://nabu.test", key)
	cat := &catalog.Service{Pool: pool, Box: box, Signer: signer}
	mode, yes := "personal", true
	item, err := cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "read-" + uuid.NewString()[:6],
		Source: &catalog.Source{Kind: "url", URL: "http://mcp.invalid"}, Mode: &mode, Published: &yes,
		PersonalAuth: &catalog.PersonalAuth{Kind: "token"}, ReadOnly: ptr(false)})
	if err != nil {
		t.Fatal(err)
	}
	adapter := "gmail"
	if err := (&comm.Service{Pool: pool}).SetSource(ctx, item.ID, &adapter, &yes); err != nil {
		t.Fatal(err)
	}
	a := newUser(t, "read-"+uuid.NewString()[:6]+"@x.org")
	s := &comm.Service{Pool: pool}
	ids, err := s.CreateBatches(ctx, a, nil, item.ID, "gmail", []collect.Thread{
		{Key: "t1", Messages: []collect.Msg{{ID: "m1"}}},
	}, false, 20, "")
	if err != nil || len(ids) != 1 {
		t.Fatal(ids, err)
	}
	run := uuid.New()
	if ok, err := s.StartBatch(ctx, a, ids[0], run, time.Minute); !ok || err != nil {
		t.Fatal(ok, err)
	}
	// the run reads the thread of the batch, and the answer names a discussion t2 the batch does
	// not list — the case of the 23 refusals of the audit: the proxy records the discussion, and
	// the run may read it
	s.ProxyRead(ctx, a, run, item.ID, "get_thread", json.RawMessage(`{"threadId":"t1"}`),
		json.RawMessage(`{"messages":[{"id":"x1","thread_id":"t2"}]}`))
	read := func(key string) string {
		args, _ := json.Marshal(map[string]string{"threadId": key})
		tools, refusal := s.ProxyGuard(ctx, a, run, item.ID, "tools/call", "get_thread", args)
		if refusal != "" {
			return refusal
		}
		if len(tools) == 0 {
			t.Fatal("a read without tools")
		}
		return ""
	}
	if refusal := read("t1"); refusal != "" {
		t.Fatalf("a thread of the batch: %s", refusal)
	}
	if refusal := read("t2"); refusal != "" {
		t.Fatalf("a thread the run has read: %s", refusal)
	}
	if refusal := read("t3"); refusal == "" {
		t.Fatal("a thread the run has not read")
	}
	// the messages of the answer are kept with their thread: the basis of a commitment
	_ = postgres.AsUser(ctx, pool, a, func(tx pgx.Tx) error {
		var thread string
		err := tx.QueryRow(ctx, `SELECT thread_key FROM comm_batch_reads WHERE batch_id = $1 AND kind = 'message' AND value = 'x1'`, ids[0]).Scan(&thread)
		if err != nil || thread != "t2" {
			t.Fatalf("the thread of a read message: %q %v", thread, err)
		}
		return nil
	})
}
