package ingest

const (
	maxUALabelBytes = 64
	maxOtherToken   = 24
	maxVersionBytes = 16
)

// ClassifyUA maps a User-Agent to a compact label written into dst and its
// family code. dst should have at least 64 bytes of capacity for zero allocs.
func ClassifyUA(ua, dst []byte) (label []byte, family int) {
	if len(ua) > MaxUserAgentBytes {
		ua = ua[:MaxUserAgentBytes]
	}
	out := dst[:0]
	appendPart := func(s string) {
		room := maxUALabelBytes - len(out)
		if room <= 0 {
			return
		}
		if len(s) > room {
			s = s[:room]
		}
		out = append(out, s...)
	}
	appendBytes := func(b []byte) {
		room := maxUALabelBytes - len(out)
		if room <= 0 {
			return
		}
		if len(b) > room {
			b = b[:room]
		}
		out = append(out, b...)
	}

	trimmed := trimUA(ua)
	if len(trimmed) == 0 {
		return append(out, "other:unknown"...), UAFamilyOther
	}

	// Bots take priority over all browser tokens.
	for _, b := range botTokens {
		if findToken(trimmed, b) {
			appendPart("bot:")
			appendPart(b.name)
			return out, UAFamilyBot
		}
	}

	// Mobile devices.
	if containsFold(trimmed, "Android") && containsFold(trimmed, "Mobile") {
		appendPart("mobile:android:")
		model := androidModel(trimmed)
		if len(model) == 0 {
			appendPart("unknown")
		} else {
			appendBytes(model)
		}
		return out, UAFamilyMobile
	}
	if containsFold(trimmed, "iPhone") {
		return append(out, "mobile:ios:iphone"...), UAFamilyMobile
	}
	if containsFold(trimmed, "iPad") {
		return append(out, "mobile:ios:ipad"...), UAFamilyMobile
	}

	// Browsers: order matters (Edge before Chrome, Chrome before Safari).
	for _, b := range browserTokens {
		if !containsFold(trimmed, b.token) {
			continue
		}
		if b.require != "" && !containsFold(trimmed, b.require) {
			continue
		}
		verToken := b.token
		if b.versionToken != "" {
			verToken = b.versionToken
		}
		ver := versionAfter(trimmed, verToken)
		appendPart("browser:")
		appendPart(b.name)
		appendPart(":")
		ver = majorMinor(ver)
		if len(ver) == 0 {
			appendPart("unknown")
		} else {
			appendBytes(ver)
		}
		return out, UAFamilyBrowser
	}

	// CLI and HTTP client libraries.
	for _, c := range cliTokens {
		if !containsFold(trimmed, c.token) {
			continue
		}
		appendPart("cli:")
		appendPart(c.name)
		appendPart(":")
		ver := versionAfter(trimmed, c.token)
		if len(ver) == 0 {
			appendPart("unknown")
		} else {
			appendBytes(ver)
		}
		return out, UAFamilyCLI
	}

	// Fallback: first token, lowercased, capped at 24 bytes.
	appendPart("other:")
	tok := firstToken(trimmed, maxOtherToken)
	for i := range tok {
		tok[i] = lowerASCII(tok[i])
	}
	if len(tok) == 0 {
		appendPart("unknown")
	} else {
		appendBytes(tok)
	}
	return out, UAFamilyOther
}

type uaBotToken struct {
	token string
	name  string
}

var botTokens = []uaBotToken{
	{"Googlebot", "googlebot"},
	{"bingbot", "bingbot"},
	{"bot", "bot"},
	{"crawler", "crawler"},
	{"spider", "spider"},
}

type uaBrowserToken struct {
	token        string
	name         string
	require      string
	versionToken string
}

var browserTokens = []uaBrowserToken{
	{token: "Edg/", name: "edge"},
	{token: "OPR/", name: "opera"},
	{token: "Firefox/", name: "firefox"},
	{token: "Chrome/", name: "chrome"},
	{token: "Safari/", name: "safari", require: "Version/", versionToken: "Version/"},
}

type uaCLIToken struct {
	token string
	name  string
}

var cliTokens = []uaCLIToken{
	{"curl/", "curl"},
	{"Wget/", "wget"},
	{"python-requests/", "python-requests"},
	{"Go-http-client/", "go-http-client"},
	{"okhttp/", "okhttp"},
	{"axios/", "axios"},
	{"PostmanRuntime/", "postmanruntime"},
}

func trimUA(b []byte) []byte {
	start := 0
	for start < len(b) && (b[start] == ' ' || b[start] == '\t' || b[start] == '\r' || b[start] == '\n') {
		start++
	}
	end := len(b)
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t' || b[end-1] == '\r' || b[end-1] == '\n') {
		end--
	}
	return b[start:end]
}

func lowerASCII(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

func isAlphaNum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func isHex(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// containsFold reports whether needle occurs in haystack, ASCII case-insensitive.
func containsFold(hay []byte, needle string) bool {
	return indexFoldFrom(hay, needle, 0) >= 0
}

func indexFoldFrom(hay []byte, needle string, from int) int {
	if needle == "" {
		return from
	}
	n := len(needle)
	if n > len(hay) {
		return -1
	}
	first := lowerASCII(needle[0])
	for i := from; i <= len(hay)-n; i++ {
		if lowerASCII(hay[i]) != first {
			continue
		}
		ok := true
		for j := 1; j < n; j++ {
			if lowerASCII(hay[i+j]) != lowerASCII(needle[j]) {
				ok = false
				break
			}
		}
		if ok {
			return i
		}
	}
	return -1
}

// findToken matches a bot token ending on a word boundary. Product names
// such as "RobotFramework" and "iRobot" are excluded by a trailing letter
// check and an explicit "robot" guard so the "bot" token is not a false
// positive, while suffix bots like "AhrefsBot" still match.
func findToken(hay []byte, tok uaBotToken) bool {
	n := len(tok.token)
	from := 0
	for {
		i := indexFoldFrom(hay, tok.token, from)
		if i < 0 {
			return false
		}
		after := i+n >= len(hay) || !isAlphaNum(hay[i+n])
		robot := i >= 2 && lowerASCII(hay[i-2]) == 'r' && lowerASCII(hay[i-1]) == 'o'
		if after && !robot {
			return true
		}
		from = i + 1
	}
}

func versionAfter(ua []byte, token string) []byte {
	i := indexFoldFrom(ua, token, 0)
	if i < 0 {
		return nil
	}
	start := i + len(token)
	end := start
	for end < len(ua) && end-start < maxVersionBytes {
		c := ua[end]
		if !(isAlphaNum(c) || c == '.' || c == '_' || c == '-') {
			break
		}
		end++
	}
	return ua[start:end]
}

// majorMinor keeps only "major.minor" digits from a version slice.
func majorMinor(ver []byte) []byte {
	if len(ver) == 0 {
		return nil
	}
	i := 0
	for i < len(ver) && ver[i] >= '0' && ver[i] <= '9' {
		i++
	}
	if i == 0 {
		return nil
	}
	if i < len(ver) && ver[i] == '.' {
		j := i + 1
		for j < len(ver) && ver[j] >= '0' && ver[j] <= '9' {
			j++
		}
		if j > i+1 {
			return ver[:j]
		}
	}
	return ver[:i]
}

// androidModel extracts the device model between the Android version and the
// "Build/" marker or closing parenthesis.
func androidModel(ua []byte) []byte {
	i := indexFoldFrom(ua, "Android", 0)
	if i < 0 {
		return nil
	}
	j := i + len("Android")
	for j < len(ua) && ua[j] != ';' && ua[j] != ')' {
		j++
	}
	if j >= len(ua) || ua[j] != ';' {
		return nil
	}
	start := j + 1
	// Find end at next ';' or ')', preferring the "Build" marker.
	end := len(ua)
	for k := start; k < len(ua); k++ {
		if ua[k] == ';' || ua[k] == ')' {
			end = k
			break
		}
	}
	if b := indexFoldFrom(ua[start:end], "Build", 0); b >= 0 {
		end = start + b
	}
	for start < end && (ua[start] == ' ' || ua[start] == '\t') {
		start++
	}
	for end > start && (ua[end-1] == ' ' || ua[end-1] == '\t') {
		end--
	}
	if end-start > maxOtherToken {
		end = start + maxOtherToken
	}
	model := ua[start:end]
	for k := range model {
		model[k] = lowerASCII(model[k])
	}
	return model
}

func firstToken(ua []byte, limit int) []byte {
	end := 0
	for end < len(ua) && end < limit {
		c := ua[end]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' || c < 0x20 || c == 0x7f {
			break
		}
		end++
	}
	return ua[:end]
}
