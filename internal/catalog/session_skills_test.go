package catalog

import "testing"

// FTR.NAB.CMN-0011 R5, qa CTX-33: a skill of a context lives under the skills
// path of its snapshot; a skill item keeps SKILL.md at the root.
func TestSkillOfPath(t *testing.T) {
	cases := []struct {
		name, prefix, want string
		ok                 bool
	}{
		{"a/SKILL.md", "", "a", true},
		{"a/b/SKILL.md", "", "", false},
		{"SKILL.md", "", "", false},
		{"a/README.md", "", "", false},
		{"skills/a/SKILL.md", "skills", "a", true},
		{"skills/SKILL.md", "skills", "", false},
		{"skills/a/b/SKILL.md", "skills", "", false},
		{"other/a/SKILL.md", "skills", "", false},
		{"tools/skills/a/SKILL.md", "tools/skills", "a", true},
	}
	for _, c := range cases {
		got, ok := skillOfPath(c.name, c.prefix)
		if got != c.want || ok != c.ok {
			t.Fatalf("%q with prefix %q: %q %v, want %q %v", c.name, c.prefix, got, ok, c.want, c.ok)
		}
	}
}

// FTR.NAB.CMN-0011 qa CTX-33: skillsPrefix is the directory of the skills of a
// context inside its snapshot, whatever form the administrator wrote the path
// in — the same shape the merge of the session strips.
func TestSkillsPrefix(t *testing.T) {
	cases := map[string]string{
		``:                              "",
		`{`:                             "",
		`{"skillsPath":""}`:             "",
		`{"skillsPath":"skills"}`:       "skills",
		`{"skillsPath":"skills/"}`:      "skills",
		`{"skillsPath":"./skills"}`:     "skills",
		`{"skillsPath":"tools/skills"}`: "tools/skills",
	}
	for meta, want := range cases {
		if got := skillsPrefix(contextMeta([]byte(meta))); got != want {
			t.Fatalf("%s: %q, want %q", meta, got, want)
		}
	}
}
