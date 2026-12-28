// Project file revisions written by the agent through the sandbox sync
// (FTR.NAB.PRJ-0001 R8–R11, R14): the sandbox calls /objects for the whole
// space, so paths under .projects/<id>/ must also update the project entry
// and its revision, otherwise /changes and the browser sync miss the change.
package space

import (
	"context"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func projectPathID(full string) (uuid.UUID, bool) {
	const prefix = ".projects/"
	if !strings.HasPrefix(full, prefix) {
		return uuid.Nil, false
	}
	rest := strings.TrimPrefix(full, prefix)
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return uuid.Nil, false
	}
	pid, err := uuid.Parse(rest[:slash])
	if err != nil {
		return uuid.Nil, false
	}
	return pid, true
}

func (s *Service) projectEntryOrNil(ctx context.Context, uid uuid.UUID, fullPath string) (*projectEntryState, error) {
	state, err := s.projectEntry(ctx, uid, fullPath)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return state, nil
}

func (s *Service) recordAgentProjectWrite(ctx context.Context, uid uuid.UUID, fullPath string, f *File) error {
	pid, ok := projectPathID(fullPath)
	if !ok {
		return nil
	}
	state, err := s.projectEntryOrNil(ctx, uid, fullPath)
	if err != nil {
		return err
	}
	origin := "cloud"
	readonly := false
	if state != nil && !state.Deleted && state.Origin == "local" {
		origin = "local"
		readonly = state.Readonly
	}
	_, err = s.appendProjectRevision(ctx, uid, pid, fullPath, f, origin, readonly, state, "agent")
	return err
}

func (s *Service) recordAgentProjectDelete(ctx context.Context, uid uuid.UUID, fullPath string) error {
	pid, ok := projectPathID(fullPath)
	if !ok {
		return nil
	}
	state, err := s.projectEntryOrNil(ctx, uid, fullPath)
	if err != nil {
		return err
	}
	if state == nil {
		entryID, _, err := s.upsertProjectEntry(ctx, uid, pid, fullPath, "cloud", false, nil)
		if err != nil {
			return err
		}
		state = &projectEntryState{EntryID: entryID}
	}
	_, err = s.Pool.Exec(ctx, `UPDATE space_file_entries SET deleted_at = now(), updated_at = now() WHERE id = $1`, state.EntryID)
	return err
}
