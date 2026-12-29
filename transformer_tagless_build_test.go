package filtrify

import (
	"os"
	"os/exec"
	"testing"
)

// TestBuildsWithoutDuckArrowTag checks that the package, and with it the v1
// Transform API, builds with no tags and no cgo. Only the v2 entry points need
// -tags=duckdb_arrow (transformerv2.go carries it), so a consumer that uses v1
// alone is not forced onto DuckDB's native libraries. Importing operatorv2 from
// an untagged file here would break that and nothing else would notice.
// operatorv2's TestBuildRequiresDuckArrowTag pins the other half: that package
// must not build without the tag.
func TestBuildsWithoutDuckArrowTag(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("the go tool is not on PATH")
	}

	cmd := exec.Command("go", "build", ".")
	cmd.Env = append(os.Environ(), "GOFLAGS=", "CGO_ENABLED=0", "GOBIN="+t.TempDir())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the package does not build without -tags=duckdb_arrow and cgo: %v\n%s", err, out)
	}
}
