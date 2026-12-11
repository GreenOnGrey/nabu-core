package catalog

import "testing"

// FTR.NAB.CMN-0001 R14, CAT-20: the address of a skill repository takes the
// short forms of a context (FTR.NAB.CMN-0011 tech §3.1); the full address is
// what the item keeps.
func TestSkillRepoAddress(t *testing.T) {
	for _, c := range []struct{ repo, want string }{
		{"owner/repo", "https://github.com/owner/repo"},
		{"gitlab.company/team/skills", "https://gitlab.company/team/skills"},
		{"https://gitlab.company/team/skills", "https://gitlab.company/team/skills"},
	} {
		it := &Item{Type: "skill", Name: "s", Source: Source{Kind: "git", Repo: c.repo, Path: "agent/skills"}}
		if err := (&Service{}).validate(it); err != nil {
			t.Fatalf("%s: %v", c.repo, err)
		}
		if it.Source.Repo != c.want {
			t.Fatalf("%s: got %s, want %s", c.repo, it.Source.Repo, c.want)
		}
	}
	bad := &Item{Type: "skill", Name: "s", Source: Source{Kind: "git", Repo: "owner"}}
	if err := (&Service{}).validate(bad); err == nil {
		t.Fatal("an address without a repository path must be refused")
	}
}
