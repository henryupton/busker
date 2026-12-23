package busker

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Prefix starts the name of everything a deployment owns. Item names can't contain
// a double hyphen, so one deployment's prefix never matches another's resources.
func Prefix(deployment string) string { return "busker-" + deployment + "--" }

// Name builds a resource name of at most limit characters. Long names keep the
// prefix and end in a hash of the full name.
func Name(deployment string, limit int, parts ...string) string {
	full := Prefix(deployment) + strings.Join(parts, "--")
	if len(full) <= limit {
		return full
	}
	sum := sha256.Sum256([]byte(full))
	return full[:limit-9] + "-" + hex.EncodeToString(sum[:])[:8]
}
