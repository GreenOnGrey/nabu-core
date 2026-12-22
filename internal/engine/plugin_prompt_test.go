package engine

import (
	"strings"
	"testing"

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
