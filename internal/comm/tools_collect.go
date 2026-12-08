package comm

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/GreenOnGrey/nabu-core/internal/collect"
	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
)

// UserInfo is what the collector needs to know of the user.
type UserInfo struct {
	Email    string
	Timezone string
}

func denied(msg string) error {
	metrics.MemoryDeniedTools.Inc()
	return &mcp.ToolError{Msg: msg}
}

// memoryTools are the tools of the memory of a run of the collector (FTR.NAB.CMN-0003 tech §5.1): a refusal of one
// of them is a note or a commitment that was not saved, so the run counts it apart (decision 64).
var memoryTools = map[string]bool{
	"comm_batch": true, "comm_topic_find": true, "comm_note_save": true, "commitment_save": true, "commitment_close": true,
}

// IsMemoryTool reports whether the tool belongs to the memory of a run of the collector. The name may carry the
// server of the call ("mcp__nabu__commitment_save"): the tool is what follows its last segment.
func IsMemoryTool(name string) bool {
	if i := strings.LastIndex(name, "__"); i >= 0 {
		name = name[i+len("__"):]
	}
	return memoryTools[name]
}

// CollectTools are the tools of a run of the collector agent (tech §5.1):
// comm_batch, comm_note_save, commitment_save and commitment_close. They
// exist only in the scope of a collector run. The user and the run come from
// the token; every argument is checked against the batch of the run, so the
// agent cannot write for another user or for a thread it was not given
// (R22, R26). The links of messages are built by the adapter, not the model.
func (s *Service) CollectTools(user func(ctx context.Context, uid uuid.UUID) UserInfo) []mcp.Tool {
	// load finds the running batch of the grant and the adapter of its item.
	load := func(ctx context.Context, g mcp.Grant) (*Batch, collect.Adapter, error) {
		if g.RunID == uuid.Nil {
			return nil, nil, denied("not_collector_run: this session is not a run of the collector")
		}
		b, err := s.RunningBatch(ctx, g.UserID, g.RunID)
		if err != nil {
			return nil, nil, &mcp.ToolError{Msg: "batch_unreadable: the batch could not be read"}
		}
		if b == nil {
			return nil, nil, denied("collector_run_over: the run is over: its batch is closed")
		}
		ad, ok := s.AdapterOf(ctx, b.ItemID)
		if !ok {
			return nil, nil, &mcp.ToolError{Msg: "source_not_communications: the source of the batch is no longer a source of communications"}
		}
		return b, ad, nil
	}
	tool := func(name, desc string, schema map[string]any, h func(ctx context.Context, g mcp.Grant, b *Batch, ad collect.Adapter, args json.RawMessage) (string, error)) mcp.Tool {
		return mcp.Tool{Name: name, Description: desc, Scope: mcp.ScopeMemoryRun, InputSchema: schema,
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				b, ad, err := load(ctx, g)
				if err != nil {
					return "", err
				}
				return h(ctx, g, b, ad, args)
			}}
	}
	return []mcp.Tool{
		tool("comm_batch", "Get the batch of this run: the threads to process, how to read each, the note already saved for a thread, all open commitments of the user (the participants of the batch first) and the commitments saved in the chat (fromChat). Call it first.",
			mcp.Schema(map[string]any{}),
			func(ctx context.Context, g mcp.Grant, b *Batch, ad collect.Adapter, _ json.RawMessage) (string, error) {
				info := UserInfo{Timezone: "UTC"}
				if user != nil {
					info = user(ctx, g.UserID)
				}
				loc, err := time.LoadLocation(info.Timezone)
				if err != nil {
					loc = time.UTC
				}
				type threadOut struct {
					ThreadKey       string             `json:"threadKey"`
					DayKey          string             `json:"dayKey"`
					Source          string             `json:"source"`
					ReadWith        collect.ToolCall   `json:"readWith"`
					AlsoReadWith    []collect.ToolCall `json:"alsoReadWith,omitempty"`
					Participants    []string           `json:"participants"`
					NewMessageIDs   []string           `json:"newMessageIds"`
					KnownMessageIDs []string           `json:"knownMessageIds"`
					Note            any                `json:"note"`
					// Previous is the last record of the same conversation before this one: the context the
					// collection continues, not a text to retell (FTR.NAB.MEM-0001 R7)
					Previous any `json:"previous"`
				}
				out := struct {
					UserEmail       string           `json:"userEmail"`
					Today           string           `json:"today"`
					Timezone        string           `json:"timezone"`
					Threads         []threadOut      `json:"threads"`
					OpenCommitments []map[string]any `json:"openCommitments"`
					Subordinates    []map[string]any `json:"subordinates"`
				}{UserEmail: info.Email, Today: s.clock().In(loc).Format(dateLayout), Timezone: loc.String(), OpenCommitments: []map[string]any{},
					Subordinates: []map[string]any{}}
				for _, email := range b.Subordinates {
					item := map[string]any{"email": email}
					if name, err := s.personName(ctx, g.UserID, email); err == nil && name != "" {
						item["name"] = name
					}
					out.Subordinates = append(out.Subordinates, item)
				}
				people := map[string]bool{}
				err = s.as(ctx, g.UserID, func(tx pgx.Tx) error {
					for _, t := range b.Threads {
						to := threadOut{ThreadKey: t.Key, DayKey: t.DayKey, Source: b.Source, ReadWith: ad.ReadCall(b.Source, t), Participants: t.Participants,
							NewMessageIDs: []string{}, KnownMessageIDs: []string{}}
						if pr, ok := ad.(collect.PartReader); ok {
							to.AlsoReadWith = pr.ReadPartCalls(b.Source, t) // FTR.NAB.ADM-0001 R9
						}
						for _, p := range t.Participants {
							people[strings.ToLower(p)] = true
						}
						var noteID uuid.UUID
						var title, summary, level, from, until string
						var edited bool
						// R11: the messages of a compacted period go into the record of that period
						key := t.DayKey
						if k, ok, err := coveringKey(ctx, tx, g.UserID, b.ItemID, b.Source, t.Key, t.DayKey); err != nil {
							return err
						} else if ok {
							key = k
						}
						err := tx.QueryRow(ctx, `SELECT id, title, summary, user_edited, level, COALESCE(to_char(period_from, 'YYYY-MM-DD'), ''), COALESCE(to_char(period_to, 'YYYY-MM-DD'), '')
							FROM comm_notes WHERE user_id = $1 AND item_id = $2 AND source = $3 AND thread_key = $4 AND day_key = $5`,
							g.UserID, b.ItemID, b.Source, t.Key, key).Scan(&noteID, &title, &summary, &edited, &level, &from, &until)
						known := map[string]bool{}
						if err == nil {
							to.Note = map[string]any{"title": title, "summary": summary, "userEdited": edited, "level": level, "periodFrom": from, "periodTo": until}
							rows, err := tx.Query(ctx, `SELECT message_id FROM comm_note_messages WHERE user_id = $1 AND note_id = $2`, g.UserID, noteID)
							if err != nil {
								return err
							}
							for rows.Next() {
								var id string
								if err := rows.Scan(&id); err != nil {
									rows.Close()
									return err
								}
								known[id] = true
							}
							rows.Close()
						}
						if prev, err := previousRecord(ctx, tx, g.UserID, b.ItemID, b.Source, t.Key, t.DayKey, noteID); err != nil {
							return err
						} else if prev != nil {
							to.Previous = prev
						}
						for _, m := range t.Messages {
							if known[m.ID] {
								to.KnownMessageIDs = append(to.KnownMessageIDs, m.ID)
							} else {
								to.NewMessageIDs = append(to.NewMessageIDs, m.ID)
							}
						}
						out.Threads = append(out.Threads, to)
					}
					return nil
				})
				if err != nil {
					return "", &mcp.ToolError{Msg: "batch_unreadable: the batch could not be read"}
				}
				// FTR.NAB.MEM-0002 R1: all open commitments of the user, up to 300, the participants of the batch
				// first, then by the due day and the date of creation. The model needs them to close a promise
				// made in another thread and to link a new one to an old one instead of saving a duplicate.
				if open, err := s.Commitments(ctx, g.UserID, CommitmentFilter{State: Open, WithNote: true}, 500); err == nil {
					sort.SliceStable(open, func(i, j int) bool {
						pi := open[i].Person != nil && people[strings.ToLower(open[i].Person.Email)]
						pj := open[j].Person != nil && people[strings.ToLower(open[j].Person.Email)]
						if pi != pj {
							return pi
						}
						if (open[i].Due == nil) != (open[j].Due == nil) {
							return open[i].Due != nil
						}
						if open[i].Due != nil && !open[i].Due.Equal(open[j].Due.Time) {
							return open[i].Due.Before(open[j].Due.Time)
						}
						return open[i].CreatedAt.Before(open[j].CreatedAt)
					})
					for _, c := range open {
						item := map[string]any{"id": c.ID, "text": c.Text, "direction": c.Direction}
						switch {
						case c.Person != nil && c.Person.Email != "":
							item["person"] = c.Person.Email
						case c.Person != nil:
							item["personName"] = c.Person.Label
						}
						if c.Due != nil {
							item["due"] = c.Due.Format(dateLayout)
						}
						out.OpenCommitments = append(out.OpenCommitments, item)
						if len(out.OpenCommitments) >= maxOpenCommitments {
							break
						}
					}
				}
				// the commitments from the chat the collector may find in mail: any person, the newest first
				// (FTR.NAB.CMN-0003 tech, decision 57)
				if chat, err := s.chatCommitments(ctx, g.UserID, maxChatCommitments); err == nil {
					for _, c := range chat {
						item := map[string]any{"id": c.ID, "text": c.Text, "direction": c.Direction, "fromChat": true}
						switch {
						case c.Person != nil && c.Person.Email != "":
							item["person"] = c.Person.Email
						case c.Person != nil:
							item["personName"] = c.Person.Label
						}
						if c.Due != nil {
							item["due"] = c.Due.Format(dateLayout)
						}
						out.OpenCommitments = append(out.OpenCommitments, item)
					}
				}
				raw, _ := json.Marshal(out)
				return string(raw), nil
			}),
		tool("comm_topic_find", "Find the user's existing topics like the key subjects you named for a thread (FTR.NAB.CMN-0003 R8). "+
			"For every name it returns the matching topics among ALL the user's topics, the best first, and a suggestion: the topic to use, or null when the name is new.",
			mcp.Schema(map[string]any{
				"names": map[string]any{"type": "array", "description": "1 to 5 key subjects of a thread: a project, product, client or matter, two or three words each",
					"items": map[string]any{"type": "string"}},
			}, "names"),
			func(ctx context.Context, g mcp.Grant, _ *Batch, _ collect.Adapter, args json.RawMessage) (string, error) {
				var in struct{ Names []string }
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				// No names is no subjects to look for, not a failure of the run: an
				// empty answer costs the collector no step (R8). More than five is
				// cut: the key subjects of a thread are the first ones it named.
				if len(in.Names) == 0 {
					empty, _ := json.Marshal(map[string]any{"results": []any{}})
					return string(empty), nil
				}
				in.Names = in.Names[:min(len(in.Names), MaxTopics)]
				found, err := s.FindTopics(ctx, g.UserID, in.Names)
				if err != nil {
					return "", &mcp.ToolError{Msg: "topics_unreadable: the topics could not be read"}
				}
				raw, _ := json.Marshal(map[string]any{"results": found})
				return string(raw), nil
			}),
		tool("comm_note_save", "Save the note of a thread of the batch: what was discussed, what was decided, what stays open. Never copy passwords, keys or tokens. "+
			"Topics: the names comm_topic_find suggested, or your own name when no existing topic is the same subject; none when the thread has no project or matter.",
			mcp.Schema(map[string]any{
				"threadKey": map[string]any{"type": "string"},
				"dayKey":    map[string]any{"type": "string", "description": "As given in the batch; empty for mail"},
				"title":     map[string]any{"type": "string", "description": "A short title of the conversation"},
				"summary":   map[string]any{"type": "string", "description": "Up to 4000 characters, in the language of the conversation"},
				"people": map[string]any{"type": "array", "description": "The participants other than the user", "items": map[string]any{"type": "object",
					"properties": map[string]any{"email": map[string]any{"type": "string"}, "name": map[string]any{"type": "string"}}, "required": []string{"email"}}},
				"topics": map[string]any{"type": "array", "description": "From 0 to 5 topics; empty for automated notices and one-off messages", "items": map[string]any{"type": "string"}},
			}, "threadKey", "title", "summary", "topics"),
			func(ctx context.Context, g mcp.Grant, b *Batch, ad collect.Adapter, args json.RawMessage) (string, error) {
				var in struct {
					ThreadKey, DayKey, Title, Summary string
					People                            []PersonIn
					Topics                            []string
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				t := b.thread(in.ThreadKey, in.DayKey)
				if t == nil {
					return "", b.threadRefusal(in.ThreadKey, in.DayKey)
				}
				// the participants are those the source named: the model cannot add an address
				allowed := map[string]bool{}
				for _, p := range t.Participants {
					allowed[strings.ToLower(p)] = true
				}
				var people []PersonIn
				for _, p := range in.People {
					if allowed[strings.ToLower(strings.TrimSpace(p.Email))] {
						people = append(people, p)
					}
				}
				for _, p := range t.Participants { // those the model left out still are participants
					found := false
					for _, x := range people {
						if strings.EqualFold(x.Email, p) {
							found = true
						}
					}
					if !found {
						people = append(people, PersonIn{Email: p})
					}
				}
				msgs := make([]Message, 0, len(t.Messages))
				for _, m := range t.Messages {
					url := m.URL
					if url == "" {
						url = ad.Link(b.Source, *t, m.ID)
					}
					msgs = append(msgs, Message{ID: m.ID, Author: m.Author, SentAt: m.SentAt, URL: url})
				}
				info := UserInfo{}
				if user != nil {
					info = user(ctx, g.UserID)
				}
				res, err := s.SaveNote(ctx, g.UserID, SaveNote{ItemID: b.ItemID, Source: b.Source, ThreadKey: t.Key, DayKey: t.DayKey, Title: in.Title, Summary: in.Summary,
					People: people, Topics: in.Topics, Messages: msgs, TimePrecision: ad.TimePrecision(b.Source), UserEmail: info.Email})
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				if res.Skipped {
					return "Skipped: the user deleted the note of this thread, it is not collected again.", nil
				}
				notes := 0
				if res.Created {
					notes = 1
				}
				_ = s.as(ctx, g.UserID, func(tx pgx.Tx) error { return s.countBatch(ctx, tx, g.UserID, b.ID, notes, res.NewMessages) })
				return fmt.Sprintf("Saved the note of %s (new messages: %d).", t.Key, res.NewMessages), nil
			}),
		tool("commitment_save", "Save a commitment found in a thread of the batch, after its note is saved: who owes what to whom. direction is mine when the user owes, theirs when it is owed to the user, subordinate when a chosen subordinate owes.",
			mcp.Schema(map[string]any{
				"threadKey":      map[string]any{"type": "string"},
				"dayKey":         map[string]any{"type": "string"},
				"text":           map[string]any{"type": "string", "description": "What to do, one sentence"},
				"direction":      map[string]any{"type": "string", "enum": []string{Mine, Theirs, Subordinate}},
				"personEmail":    map[string]any{"type": "string", "description": "The other side: a participant of the thread"},
				"due":            map[string]any{"type": "string", "description": "The due day YYYY-MM-DD when the text names it; omit otherwise"},
				"basisMessageId": map[string]any{"type": "string", "description": "The message the commitment comes from"},
				"sameAs":         map[string]any{"type": "string", "description": "The id of any open commitment of the batch that is this same commitment: it is linked to the thread instead of a second one"},
			}, "threadKey", "text", "direction"),
			func(ctx context.Context, g mcp.Grant, b *Batch, _ collect.Adapter, args json.RawMessage) (string, error) {
				var in struct {
					ThreadKey, DayKey, Text, Direction, PersonEmail, Due, BasisMessageID, SameAs string
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				t, byBasis := b.threadOfCommitment(in.ThreadKey, in.DayKey, in.BasisMessageID)
				if t == nil {
					return "", b.commitmentRefusal(in.ThreadKey, in.DayKey, in.BasisMessageID)
				}
				sc := SaveCommitment{ItemID: b.ItemID, Source: b.Source, ThreadKey: t.Key, DayKey: t.DayKey, Text: in.Text, Direction: in.Direction}
				for _, p := range t.Participants {
					if strings.EqualFold(p, strings.TrimSpace(in.PersonEmail)) {
						sc.PersonEmail = p
					}
				}
				for _, m := range t.Messages {
					if m.ID == in.BasisMessageID {
						sc.BasisMessageID = m.ID
					}
				}
				if in.Due != "" {
					d, err := ParseDate(in.Due)
					if err != nil {
						return "", &mcp.ToolError{Msg: "due is YYYY-MM-DD"}
					}
					sc.Due = &d
				}
				if sc.Direction == Subordinate && !b.isSubordinate(sc.PersonEmail) {
					return "", &mcp.ToolError{Msg: "not_a_subordinate: direction subordinate needs the person of the commitment among the subordinates of this batch; use mine or theirs otherwise"}
				}
				if in.SameAs != "" {
					same, err := uuid.Parse(in.SameAs)
					if err != nil {
						return "", &mcp.ToolError{Msg: "invalid sameAs"}
					}
					sc.SameAs = &same
				}
				// FTR.NAB.CMN-0003 decision 64: the thread of the basis message is the one the commitment belongs
				// to, and the answer names it so the next call of the run uses the key of the batch.
				note := ""
				if byBasis {
					note = fmt.Sprintf(" It belongs to the thread %s: the key you named is not in the batch of this run.", threadLabel(*t))
				}
				id, err := s.SaveCommitment(ctx, g.UserID, sc)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				if sc.SameAs != nil {
					return "Linked the commitment " + id.String() + " from the chat to the thread." + note, nil
				}
				return "Saved the commitment " + id.String() + "." + note, nil
			}),
		tool("commitment_close", "Close an open commitment from the batch's list when a new message shows it is done; name the message.",
			mcp.Schema(map[string]any{
				"commitmentId":   map[string]any{"type": "string"},
				"basisMessageId": map[string]any{"type": "string", "description": "The message that shows it is done, from any thread of the batch"},
			}, "commitmentId", "basisMessageId"),
			func(ctx context.Context, g mcp.Grant, b *Batch, _ collect.Adapter, args json.RawMessage) (string, error) {
				var in struct {
					CommitmentID, BasisMessageID string
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				id, err := uuid.Parse(in.CommitmentID)
				if err != nil {
					return "", &mcp.ToolError{Msg: "invalid commitmentId"}
				}
				// FTR.NAB.CMN-0003 R12: the basis is a message of this run — any
				// thread of it, not only the one the collector named: a commitment
				// is often closed by a letter of another thread.
				if b.threadOf(in.BasisMessageID) == nil {
					return "", denied("commitment_basis_not_in_batch: the message " + in.BasisMessageID + " is not in the batch of this run: pass basisMessageId of a message that shows the commitment is done, from any thread of the batch (" + b.threadHint() + ")")
				}
				basis := in.BasisMessageID
				// FTR.NAB.MEM-0002 R2: any open commitment of the user may be closed; the basis is what comes from
				// the batch. The promise may have been made in another thread or by another person.
				open, err := s.Commitments(ctx, g.UserID, CommitmentFilter{State: Open}, 500)
				if err != nil {
					return "", &mcp.ToolError{Msg: "commitments_unreadable: the commitments could not be read"}
				}
				listed := false
				for _, c := range open {
					if c.ID == id {
						listed = true
					}
				}
				if !listed {
					return "", denied("commitment_not_open: the commitment is not among the open commitments of the user: pass commitmentId of an openCommitments item, and basisMessageId of a message of this batch that shows it is done")
				}
				done := Done
				c, err := s.UpdateCommitment(ctx, g.UserID, id, CommitmentPatch{State: &done, CloseBasisMessageID: basis}, ByCollector)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				return "Closed: " + c.Text, nil
			}),
	}
}
