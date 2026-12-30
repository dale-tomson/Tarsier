package ingest

const (
	maxRouteBytes    = 128
	maxRouteSegments = 8
	idSegment        = ":id"
)

// NormalizeRoute collapses a request path into a bounded route template
// written into dst. Query strings and fragments are stripped.
func NormalizeRoute(path []byte, dst []byte) []byte {
	end := len(path)
	for i := 0; i < len(path); i++ {
		if path[i] == '?' || path[i] == '#' {
			end = i
			break
		}
	}
	path = path[:end]

	out := dst[:0]
	out = append(out, '/')
	segCount := 0
	segStart := 0
	for i := 0; i <= len(path); i++ {
		if i < len(path) && path[i] != '/' {
			continue
		}
		seg := path[segStart:i]
		segStart = i + 1
		if len(seg) == 0 {
			continue
		}
		if segCount >= maxRouteSegments {
			break
		}
		norm := seg
		if isDynamicSegment(seg) {
			norm = []byte(idSegment)
		}
		needed := len(norm)
		if segCount > 0 {
			needed++
		}
		room := maxRouteBytes - len(out)
		if room <= 0 {
			break
		}
		if needed > room {
			// Truncate to the byte cap without leaving a dangling separator.
			if segCount > 0 && room == 1 {
				break
			}
			if segCount > 0 {
				out = append(out, '/')
			}
			rem := maxRouteBytes - len(out)
			out = append(out, norm[:rem]...)
			break
		}
		if segCount > 0 {
			out = append(out, '/')
		}
		out = append(out, norm...)
		segCount++
	}
	return out
}

func isDynamicSegment(seg []byte) bool {
	if len(seg) > 32 {
		return true
	}
	if allDigits(seg) {
		return true
	}
	if len(seg) >= 8 {
		allHex := true
		hasLetter := false
		for _, c := range seg {
			if !isHex(c) {
				allHex = false
				break
			}
			if (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
				hasLetter = true
			}
		}
		if allHex && hasLetter {
			return true
		}
	}
	return false
}

func allDigits(seg []byte) bool {
	if len(seg) == 0 {
		return false
	}
	for _, c := range seg {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
