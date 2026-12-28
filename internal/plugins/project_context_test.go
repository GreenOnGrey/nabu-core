package plugins

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
)

// FTR.NAB.PRJ-0001 R14/R15: a plugin tool token carries the project of its
// conversation so project tools can resolve the current topic project.
func TestTokenConvProjectClaim(t *testing.T) {
	s := &Service{Signer: jwt.NewSigner("https://nabu", []byte("plugins-test-key"))}
	uid, conv, pid := uuid.New(), uuid.New(), uuid.New()
	tok := s.tokenConvProjectTTL("projects", uid, "user", conv, pid.String(), time.Minute)
	claims, err := s.Signer.Verify(tok, Audience("projects"))
	if err != nil {
		t.Fatal(err)
	}
	if claims.User != uid.String() || claims.Conversation != conv.String() || claims.Project != pid.String() {
		t.Fatalf("claims = user %q conversation %q project %q", claims.User, claims.Conversation, claims.Project)
	}
	without := s.tokenConvTTL("projects", uid, "internal", uuid.Nil, time.Minute)
	plain, err := s.Signer.Verify(without, Audience("projects"))
	if err != nil {
		t.Fatal(err)
	}
	if plain.Conversation != "" || plain.Project != "" {
		t.Fatalf("internal token leaked conversation project: %+v", plain)
	}
}
