package busker

import (
	"strings"
	"testing"
)

func TestName(t *testing.T) {
	if got := Name("prod", 64, "crm-invoice-paid", "billing"); got != "busker-prod--crm-invoice-paid--billing" {
		t.Errorf("got %q", got)
	}
	long := strings.Repeat("a", 80)
	a, b := Name("prod", 64, long, "x"), Name("prod", 64, long, "y")
	if len(a) != 64 || !strings.HasPrefix(a, Prefix("prod")) {
		t.Errorf("long name %q should keep the prefix and fit in 64", a)
	}
	if a == b {
		t.Error("different long names must not collide")
	}
	if strings.HasPrefix(Name("prod-eu", 64, "crm"), Prefix("prod")) {
		t.Error("prod must not match prod-eu")
	}
}
