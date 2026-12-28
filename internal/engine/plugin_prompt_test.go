package engine

import (
	"strings"
	"testing"

	"github.com/GreenOnGrey/nabu-core/internal/plugins"
	"github.com/GreenOnGrey/nabu-core/internal/users"
)

// FTR.NAB.PLG-0001: an active plugin brings its prompt into the personal agent
// instructions and into the profile update of an open session.
func TestPersonaPluginPrompts(t *testing.T) {
	p := Persona{User: &users.User{Email: "zakhar@x.org", Timezone: "Europe/Moscow"},
		Plugins: []string{"For charts use dashboard_visualization_create instead of images."}}
	p.Agent.Name, p.Agent.Tone = "Захар", "business"
	in := p.Instructions()
	if !strings.Contains(in, "Instructions of active plugins") || !strings.Contains(in, "dashboard_visualization_create") {
		t.Fatalf("plugin prompt is missing:\n%s", in)
	}
	if !strings.Contains(p.Update(), "dashboard_visualization_create") {
		t.Fatalf("profile update misses the plugin prompt:\n%s", p.Update())
	}
	without := p
	without.Plugins = nil
	if without.Hash() == p.Hash() {
		t.Fatal("plugin prompts do not change the persona hash")
	}
	if strings.Contains(without.Instructions(), "dashboard_visualization_create") {
		t.Fatal("inactive plugin prompt leaked into instructions")
	}
	if !strings.Contains(without.Update(), "No plugin instructions are active now") {
		t.Fatalf("profile update must clear inactive plugin instructions:\n%s", without.Update())
	}
}

// FTR.NAB.PRJ-0001 R14, R15 (qa PRJ-79): a project topic brings its card,
// project path, user instructions and pinned facts into the system prompt and
// tells the agent to inspect existing files before creating or editing.
func TestPersonaProjectContext(t *testing.T) {
	p := Persona{User: &users.User{Email: "zakhar@x.org", Timezone: "Europe/Moscow", Language: "ru"}}
	p.Agent.Name, p.Agent.Tone = "Захар", "business"
	project := &plugins.AgentProjectContext{
		ProjectID: "11111111-1111-4111-8111-111111111111",
		Name:      "Квартальный отчёт",
		Path:      ".projects/11111111-1111-4111-8111-111111111111/",
		MountMode: "read_only", MountStatus: "active",
		Instructions: "Отвечай кратко и ссылайся на файлы проекта.",
		PinnedFacts:  []plugins.ProjectFact{{ID: "f1", Text: "Отчёт сдают в пятницу", Version: 2}},
	}
	p.Project = project
	in := p.Instructions()
	for _, want := range []string{
		"Квартальный отчёт",
		".projects/11111111-1111-4111-8111-111111111111/",
		"Mount: status=active, mode=read_only",
		"Отвечай кратко и ссылайся на файлы проекта.",
		"Отчёт сдают в пятницу",
		"Before creating or editing any file, inspect the existing project files first",
		"project_info() without projectId",
	} {
		if !strings.Contains(in, want) {
			t.Fatalf("project context misses %q:\n%s", want, in)
		}
	}
	update := p.Update()
	if !strings.Contains(update, "Отчёт сдают в пятницу") || !strings.Contains(update, "read_only") {
		t.Fatalf("profile update misses project context:\n%s", update)
	}
	withoutProject := p
	withoutProject.Project = nil
	if withoutProject.Hash() == p.Hash() {
		t.Fatal("project context does not change the persona hash")
	}
	if strings.Contains(withoutProject.Instructions(), "Квартальный отчёт") {
		t.Fatal("project context leaked into a turn without a project")
	}
	if !strings.Contains(withoutProject.Update(), "No project context is active now") {
		t.Fatalf("profile update must clear inactive project context:\n%s", withoutProject.Update())
	}
	changed := p
	changedProject := *project
	changedProject.MountStatus = "none"
	changed.Project = &changedProject
	if changed.Hash() == p.Hash() {
		t.Fatal("mount state does not change the persona hash")
	}
}
