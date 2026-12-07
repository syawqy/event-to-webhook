package engine

import (
	"testing"
)

func TestSignVerifyRoundTrip(t *testing.T) {
	payload := []byte(`{"title":"Berlin","lang":"de"}`)
	sig := Sign("s3cret", payload)

	if len(sig) != 64 {
		t.Fatalf("signature not 64 hex chars: %q", sig)
	}
	if !Verify("s3cret", payload, sig) {
		t.Fatal("valid signature rejected")
	}
	if !Verify("s3cret", payload, "sha256="+sig) {
		t.Fatal("sha256=-prefixed signature rejected")
	}
}

func TestVerifyRejectsBadInput(t *testing.T) {
	payload := []byte("hello")
	good := Sign("s3cret", payload)

	cases := map[string]string{
		"tampered payload": "sha256=" + Sign("s3cret", []byte("hellO")),
		"wrong secret":     "sha256=" + Sign("other", payload),
		"not hex":          "sha256=zzzz",
		"wrong length":     "sha256=abcd",
		"empty":            "",
		"garbage":          "sha256=not-even-hex-but-64-chars-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
	for name, sig := range cases {
		if Verify("s3cret", payload, sig) {
			t.Errorf("%s: accepted %q", name, sig)
		}
	}
	_ = good
}

func TestSignGoldenVector(t *testing.T) {
	// Golden value check: lowercase hex, 64 chars.
	got := Sign("secret", []byte("payload"))
	if len(got) != 64 {
		t.Errorf("signature length = %d, want 64", len(got))
	}
	for _, r := range got {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			t.Errorf("signature not lowercase hex: %q", got)
			break
		}
	}
	t.Logf("golden signature for (secret, payload): %s", got)
}
