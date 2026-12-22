package chat

import (
	"encoding/json"
	"testing"
)

// FTR.NAB.DSH-0002: a plugin card keeps the plugin id in messages.card so the
// host can load the renderer of the right plugin.
func TestCardJSONKeepsPluginID(t *testing.T) {
	raw := cardJSON("dashboards", "card-1", "visualization", json.RawMessage(`{"title":"T"}`))
	var card map[string]any
	if err := json.Unmarshal(raw, &card); err != nil {
		t.Fatal(err)
	}
	if card["pluginId"] != "dashboards" || card["cardId"] != "card-1" || card["cardKey"] != "visualization" {
		t.Fatalf("card = %s", raw)
	}
}
