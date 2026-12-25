package models

import (
	"testing"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
)

// LIT-03 (FTR.NAB.CMN-0012 R1): identityHeaders is available only for an
// OpenAI-compatible connection.
func TestIdentityHeadersValidation(t *testing.T) {
	ok := Input{Type: TypeOpenAICompatible, BaseURL: "http://litellm:4000/v1", Name: "LiteLLM", IdentityHeaders: true}
	if err := ok.normalize(); err != nil {
		t.Fatalf("openai_compatible with identityHeaders: %v", err)
	}
	for _, typ := range []string{TypeDeepSeek, TypeZAI, TypeGigaChat} {
		in := Input{Type: typ, Name: "x", BaseURL: "https://example.com", IdentityHeaders: true}
		err := in.normalize()
		if apperr.CodeOf(err) != "invalid_identity_headers" {
			t.Fatalf("%s: expected invalid_identity_headers, got %v", typ, err)
		}
	}
}
