package nodes

import (
	"fmt"
	"unicode/utf8"
)

// maxNodeNameLen is the longest node name Kubernetes accepts (a DNS-1123 subdomain, 253 bytes).
const maxNodeNameLen = 253

// nodeNameMismatchError describes a stats summary that was dropped because the node name inside
// it differs from the name of the Node it was requested for. The reported name comes from the
// response body, so it is cut to maxNodeNameLen bytes and quoted before it reaches an error
// message or a log line.
func nodeNameMismatchError(queried, reported string) error {
	if len(reported) > maxNodeNameLen {
		cut := maxNodeNameLen
		for cut > 0 && !utf8.RuneStart(reported[cut]) {
			cut--
		}
		reported = reported[:cut] + "..."
	}
	return fmt.Errorf("node data for %q was dropped: the kubelet reported node name %q", queried, reported)
}
