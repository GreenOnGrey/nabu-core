package engine

import "testing"

// LIT-07 (FTR.NAB.CMN-0012 R2, A4): the session fingerprint includes the
// forwarded email, so a changed email reopens the session instead of patching
// Pi with the old header.
func TestSessionModelKeyIdentity(t *testing.T) {
	spec := testSpec(false)
	spec.SendUserEmail = true
	a := sessionModelKeyFor(spec, "a@corp.ru")
	b := sessionModelKeyFor(spec, "b@corp.ru")
	if a == b {
		t.Fatalf("different emails share a fingerprint: %q", a)
	}
	if sessionModelKeyFor(spec, "A@corp.ru") != a {
		t.Fatal("email case changed the fingerprint")
	}
	if !canPatchSessionFor(a, spec, "a@corp.ru") {
		t.Fatal("the same email should keep the session")
	}
	if canPatchSessionFor(a, spec, "b@corp.ru") {
		t.Fatal("a changed email must reopen the session")
	}
	if sessionCodemodeBit(a) != "c0" {
		t.Fatalf("codemode bit with identity: %q", sessionCodemodeBit(a))
	}
	off := spec
	off.SendUserEmail = false
	if sessionModelKeyFor(off, "a@corp.ru") != sessionModelKey(off) {
		t.Fatal("the switch off must keep the previous fingerprint")
	}
}
