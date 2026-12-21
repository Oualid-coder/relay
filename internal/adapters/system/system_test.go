package system

import (
	"regexp"
	"testing"

	"relay/internal/domain"
)

func TestCodeGenerator(t *testing.T) {
	seen := map[string]bool{}
	for range 200 {
		code, err := CodeGenerator{}.Generate()
		if err != nil {
			t.Fatal(err)
		}
		if err := domain.ValidateCode(code); err != nil {
			t.Fatalf("generated %q: %v", code, err)
		}
		seen[code] = true
	}
	if len(seen) < 190 {
		t.Errorf("only %d distinct codes out of 200: generator looks broken", len(seen))
	}
}

func TestIDGenerator(t *testing.T) {
	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	a, err := IDGenerator{}.NewID()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := IDGenerator{}.NewID()
	if !uuid.MatchString(a) || a == b {
		t.Errorf("ids = %q, %q", a, b)
	}
}
