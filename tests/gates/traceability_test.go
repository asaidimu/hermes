package gates

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestGate_X_G6_GateTraceability pins X-G6: every gate ID listed in the
// registry file has a test named TestGate_<ID>_* in this package.
func TestGate_X_G6_GateTraceability(t *testing.T) {
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var sources []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".go") {
			b, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			sources = append(sources, string(b))
		}
	}
	all := strings.Join(sources, "\n")
	for _, id := range gateRegistry {
		want := "func TestGate_" + strings.ReplaceAll(id, "-", "_") + "_"
		if !strings.Contains(all, want) {
			t.Errorf("gate %s is listed in the registry but has no test named TestGate_%s_*", id, strings.ReplaceAll(id, "-", "_"))
		}
	}
}
