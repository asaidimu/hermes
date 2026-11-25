package gates

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// X-G4: docs match code — the README's node table equals the registry
// ---------------------------------------------------------------------------

func TestGate_X_G4_ReadmeNodeListMatchesRegistry(t *testing.T) {
	readme, err := os.ReadFile(repoRoot(t) + "/README.md")
	require.NoError(t, err)

	// The node table rows: "| `kind` | type | description |".
	rowRe := regexp.MustCompile("(?m)^\\| `([a-z-]+)` \\| (\\w+) \\|")
	table := rowRe.FindAllStringSubmatch(string(readme), -1)
	require.NotEmpty(t, table, "the README must carry a node table")

	documented := map[string]string{}
	for _, row := range table {
		documented[row[1]] = row[2]
	}

	registered := nodekit.Registry()
	// Every registered kind is documented with its declared type. The
	// gates' synthetic "fx-" fixture nodes are test infrastructure, not
	// engine nodes — out of the README's scope.
	for kind, def := range registered {
		if strings.HasPrefix(kind, "fx-") {
			continue
		}
		want, ok := documented[kind]
		require.True(t, ok, "registered node %q is missing from the README node table", kind)
		require.Equal(t, def.Type, want, "README type for %q", kind)
	}
	// Every documented kind is registered (no stale rows).
	for kind := range documented {
		_, ok := registered[kind]
		require.True(t, ok, "README documents node %q but the registry has no such kind (docs drift)", kind)
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	require.NoError(t, err)
	return filepath.Clean(filepath.Join(dir, "..", ".."))
}

// ---------------------------------------------------------------------------
// X-G7: engine neutrality — core packages contain no domain vocabulary
// ---------------------------------------------------------------------------

// neutralPkgs are the core engine packages the denylist scans.
var neutralPkgs = []string{
	"pkg/pipeline",
	"pkg/nodekit",
	"pkg/actionlog",
	"pkg/replay",
	"internal/runtime",
}

// domainTerms: currency/payment vocabulary and model/agent vocabulary
// (word-boundary matched, so "concurrency" never matches "currency").
var domainTerms = []string{
	"payment", "payments", "invoice", "refund", "charge", "charged",
	"currency", "usd", "eur", "dollar", "money", "ledger",
	"tax", "agent", "agents", "llm", "prompt", "prompts",
	"openai", "anthropic", "gpt", "token", "tokens",
}

// allowlist: reviewed occurrences (each carries a reason).
var allowlist = map[string]map[string]string{
	"pkg/nodekit": {
		"gemini": "a historical review note documents that a former gemini node was removed — the reference is the removal record itself",
	},
}

func TestGate_X_G7_EngineNeutrality(t *testing.T) {
	root := repoRoot(t)
	termRes := regexp.MustCompile(`\b(` + strings.Join(domainTerms, "|") + `)\b`)

	for _, pkg := range neutralPkgs {
		files, err := filepath.Glob(filepath.Join(root, pkg, "*.go"))
		require.NoError(t, err, pkg)
		require.NotEmpty(t, files, "the core package %s must exist", pkg)
		for _, file := range files {
			// Test files are excluded: fixtures and gates legitimately name
			// denylist-shaped words while testing neutrality itself.
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			raw, err := os.ReadFile(file)
			require.NoError(t, err)
			for _, m := range termRes.FindAllString(string(raw), -1) {
				term := strings.ToLower(m)
				allowed, ok := allowlist[pkg][term]
				if ok {
					continue
				}
				// The allowlist entry names the WORD; a reviewed entry may
				// cover the whole file with a "*"-style reason.
				_, anyWord := allowlist[pkg]["*"]
				if anyWord {
					continue
				}
				t.Errorf("%s/%s contains domain vocabulary %q (engine core must stay domain-neutral; add a reviewed allowlist entry if this is a false positive)",
					pkg, filepath.Base(file), term)
				_ = allowed
			}
		}
	}
}
