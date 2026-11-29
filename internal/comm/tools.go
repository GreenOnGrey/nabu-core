package comm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
)

// Tools are comm_search, commitment_list, commitment_update and commitment_create of the
// built-in MCP: how the personal agent uses what was collected (R12, R20,
// tech §5.2). They are offered only to a user who consented, so group and
// service agents never see them (R22). The user
// comes from the token of the session, never from the arguments.
// noteURL builds the link that opens a note in the Memory section; today
// gives the current day of the user.
func (s *Service) Tools(noteURL func(id uuid.UUID) string, today func(ctx context.Context, uid uuid.UUID) time.Time) []mcp.Tool {
	// offered to a user who consented — also after the function was switched
	// off: what is collected stays available to the user and the agent (R24)
	available := func(ctx context.Context, g mcp.Grant) bool {
		ok, err := s.Consented(ctx, g.UserID)
		return err == nil && ok
	}
	tagID := func(ctx context.Context, uid uuid.UUID, kind, name string) (*uuid.UUID, error) {
		if strings.TrimSpace(name) == "" {
			return nil, nil
		}
		l, err := s.Tags(ctx, uid, kind, name, 5, nil)
		if err != nil {
			return nil, err
		}
		if len(l) == 0 {
			return nil, &mcp.ToolError{Msg: fmt.Sprintf("No %s like %q in the collected communications.", kind, name)}
		}
		return &l[0].ID, nil
	}
	return []mcp.Tool{
		{Name: "comm_search", ReadOnly: true, Available: available,
			Description: "Search the notes of the user's work communications (mail threads and chats collected into memory): what was discussed and agreed, with whom and on what topic. " +
				"Use it when the user asks about past correspondence or agreements. Give the links from the result in your answer. " +
				"A record is a chat for a day, a week or a month, or a whole mail thread; for a question about more than a week prefer the week and month records " +
				"that cover the period, and name the level and the period of a record you answer from.",
			InputSchema: mcp.Schema(map[string]any{
				"query":  map[string]any{"type": "string", "description": "What to look for, in the user's words"},
				"person": map[string]any{"type": "string", "description": "A name or an email of a participant"},
				"topic":  map[string]any{"type": "string", "description": "A topic"},
				"source": map[string]any{"type": "string", "description": "A source, e.g. gmail"},
				"from":   map[string]any{"type": "string", "description": "From this date, YYYY-MM-DD"},
				"to":     map[string]any{"type": "string", "description": "Before this date, YYYY-MM-DD"},
				"limit":  map[string]any{"type": "integer", "description": "Up to 20, default 8"},
			}),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					Query, Person, Topic, Source, From, To string
					Limit                                  int
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				f := Filter{Query: in.Query, Source: in.Source}
				var err error
				if f.Person, err = tagID(ctx, g.UserID, KindPerson, in.Person); err != nil {
					return "", err
				}
				if f.Topic, err = tagID(ctx, g.UserID, KindTopic, in.Topic); err != nil {
					return "", err
				}
				for _, d := range []struct {
					v   string
					dst **time.Time
				}{{in.From, &f.From}, {in.To, &f.To}} {
					if d.v != "" {
						t, err := ParseDate(d.v)
						if err != nil {
							return "", &mcp.ToolError{Msg: "dates are YYYY-MM-DD"}
						}
						*d.dst = &t.Time
					}
				}
				if in.Limit <= 0 || in.Limit > 20 {
					in.Limit = 8
				}
				var notes []Note
				if strings.TrimSpace(f.Query) == "" {
					l, err := s.List(ctx, g.UserID, f, pageOf(in.Limit))
					if err != nil {
						return "", &mcp.ToolError{Msg: err.Error()}
					}
					notes = l.Items
				} else if notes, err = s.Search(ctx, g.UserID, f, in.Limit); err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				if len(notes) == 0 {
					return "No notes found.", nil
				}
				var b strings.Builder
				for _, n := range notes {
					full, err := s.Get(ctx, g.UserID, n.ID)
					if err != nil {
						continue
					}
					// FTR.NAB.MEM-0001 R19: the level and the period of the record
					fmt.Fprintf(&b, "## %s\n%s %s–%s · %s · days: %d · messages: %d\n", full.Title, full.Level, full.PeriodFrom, full.PeriodTo, full.Source, full.Days, full.MessageCount)
					if len(full.People) > 0 {
						b.WriteString("People: " + labels(full.People) + "\n")
					}
					if len(full.Topics) > 0 {
						b.WriteString("Topics: " + labels(full.Topics) + "\n")
					}
					b.WriteString(*full.Summary + "\n")
					for _, a := range full.Appended {
						b.WriteString("Added later: " + a.Text + "\n")
					}
					for _, c := range full.Commitments {
						if c.State == Open {
							b.WriteString("Open commitment: " + describeCommitment(&c) + "\n")
						}
					}
					if noteURL != nil {
						b.WriteString("Note: " + noteURL(full.ID) + "\n")
					}
					for i, m := range full.Messages {
						if m.URL == "" || i >= 3 {
							continue
						}
						b.WriteString("Source: " + m.URL + "\n")
					}
					b.WriteString("\n")
				}
				return b.String(), nil
			}},
		{Name: "commitment_list", ReadOnly: true, Available: available,
			Description: "List the user's commitments found in their communications: what the user owes (mine), what is owed to the user (theirs) and what the chosen subordinates owe (subordinate), with due days.",
			InputSchema: mcp.Schema(map[string]any{
				"state":     map[string]any{"type": "string", "enum": []string{"open", "closed", "all"}, "description": "Default open"},
				"direction": map[string]any{"type": "string", "enum": []string{"mine", "theirs", "subordinate"}},
				"person":    map[string]any{"type": "string", "description": "A name or an email"},
				"dueBefore": map[string]any{"type": "string", "description": "Due before this date, YYYY-MM-DD"},
			}),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct{ State, Direction, Person, DueBefore string }
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				f := CommitmentFilter{State: in.State, Direction: in.Direction}
				if today != nil {
					f.Today = today(ctx, g.UserID)
				}
				var err error
				if f.Person, err = tagID(ctx, g.UserID, KindPerson, in.Person); err != nil {
					return "", err
				}
				if in.DueBefore != "" {
					d, err := ParseDate(in.DueBefore)
					if err != nil {
						return "", &mcp.ToolError{Msg: "dueBefore is YYYY-MM-DD"}
					}
					f.DueBefore = &d.Time
				}
				l, err := s.Commitments(ctx, g.UserID, f, 100)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				if len(l) == 0 {
					return "No commitments.", nil
				}
				var b strings.Builder
				for i := range l {
					fmt.Fprintf(&b, "- [%s] %s\n", l[i].ID, describeCommitment(&l[i]))
				}
				return b.String(), nil
			}},
		{Name: "commitment_update", Available: available,
			Description: "Close, cancel or reopen a commitment of the user, or change its due day — when the user says something is done (\"I sent the report\", \"1 and 3 are done\" in reply to a digest), " +
				"is no longer needed, or moved. Find the id with commitment_list first; after the change name what you changed.",
			InputSchema: mcp.Schema(map[string]any{
				"id":    map[string]any{"type": "string"},
				"state": map[string]any{"type": "string", "enum": []string{"open", "done", "cancelled"}},
				"due":   map[string]any{"type": "string", "description": "A new due day YYYY-MM-DD, or an empty string for no due day"},
			}, "id"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					ID    string  `json:"id"`
					State *string `json:"state"`
					Due   *string `json:"due"`
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				id, err := uuid.Parse(in.ID)
				if err != nil {
					return "", &mcp.ToolError{Msg: "invalid id"}
				}
				p := CommitmentPatch{State: in.State}
				if in.Due != nil {
					p.SetDue = true
					if *in.Due != "" {
						d, err := ParseDate(*in.Due)
						if err != nil {
							return "", &mcp.ToolError{Msg: "due is YYYY-MM-DD"}
						}
						p.Due = &d
					}
				}
				c, err := s.UpdateCommitment(ctx, g.UserID, id, p, ByAgent)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				return "Updated: " + describeCommitment(c), nil
			}},
		// FTR.NAB.CMN-0003 R11, tech decision 57: the agent proposes a commitment it notices in the chat and saves
		// it after the user's yes; the collector later links the same commitment found in mail to it.
		{Name: "commitment_create", Available: available,
			Description: "Save a new commitment of the user from this conversation: something the user promised to do (mine) or someone promised the user (theirs). " +
				"When you notice such a promise in the conversation, first ask the user whether to save it, naming what, with whom and the due day; call this tool only after the user agrees. " +
				"When the user asks you to remember or save a commitment, call it without asking again. After saving, name what you saved.",
			InputSchema: mcp.Schema(map[string]any{
				"text":      map[string]any{"type": "string", "description": "What to do, one sentence"},
				"direction": map[string]any{"type": "string", "enum": []string{Mine, Theirs}, "description": "mine when the user owes it, theirs when it is owed to the user"},
				"person":    map[string]any{"type": "string", "description": "The other side: a name or an email; a name not in the memory creates a person without an email (FTR.NAB.MEM-0003 R6); omit when there is none"},
				"due":       map[string]any{"type": "string", "description": "The due day YYYY-MM-DD; omit when there is none"},
			}, "text", "direction"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct{ Text, Direction, Person, Due string }
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				cc := ChatCommitment{Text: in.Text, Direction: in.Direction, Conversation: g.Conversation}
				if p := strings.TrimSpace(in.Person); strings.Contains(p, "@") {
					cc.PersonEmail = p // the exact email: an existing person or a new one
				} else if p != "" {
					l, err := s.Tags(ctx, g.UserID, KindPerson, p, 5, nil)
					if err != nil {
						return "", &mcp.ToolError{Msg: err.Error()}
					}
					var exact []Tag
					for _, t := range l {
						if sameName(t.Label, p) {
							exact = append(exact, t)
						}
					}
					switch {
					case len(exact) == 1:
						cc.Person = &exact[0].ID
					case len(exact) == 0 && len(l) == 1:
						cc.Person = &l[0].ID
					case len(l) == 0:
						// FTR.NAB.MEM-0003 R6: a person known only by a name is saved without an email
						cc.PersonName = p
					default:
						names := make([]string, len(l))
						for i, t := range l {
							names[i] = t.Label + " <" + t.Email + ">"
						}
						return "", &mcp.ToolError{Msg: fmt.Sprintf("Several people match %q: %s. Pass the email of the right one.", p, strings.Join(names, ", "))}
					}
				}
				if in.Due != "" {
					d, err := ParseDate(in.Due)
					if err != nil {
						return "", &mcp.ToolError{Msg: "due is YYYY-MM-DD"}
					}
					cc.Due = &d
				}
				c, err := s.CreateCommitment(ctx, g.UserID, cc)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				return fmt.Sprintf("Saved [%s]: %s", c.ID, describeCommitment(c)), nil
			}},
	}
}

func labels(tags []Tag) string {
	out := make([]string, len(tags))
	for i, t := range tags {
		out[i] = t.Label
	}
	return strings.Join(out, ", ")
}

func describeCommitment(c *Commitment) string {
	who := ""
	if c.Person != nil {
		who = ", with " + c.Person.Label
	}
	due := "no due day"
	if c.Due != nil {
		due = "due " + c.Due.Format(dateLayout)
		if c.Overdue {
			due += " (overdue)"
		}
	}
	return fmt.Sprintf("%s — %s%s, %s, %s", c.Text, c.Direction, who, due, c.State)
}

func pageOf(limit int) httpx.Page { return httpx.Page{Limit: limit} }

// sameName compares two names of a person as the user types them: without case and with ё as е.
func sameName(a, b string) bool {
	fold := strings.NewReplacer("ё", "е", "Ё", "е")
	return strings.EqualFold(fold.Replace(strings.TrimSpace(a)), fold.Replace(strings.TrimSpace(b)))
}
