package config

import (
	"fmt"
	"os"
	"regexp"
	"strings"
)

var validVarNameRegex = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ExpandEnv substitutes environment variables in the format ${VAR} or ${VAR:-default}.
// Raw '$' characters not enclosed in '${...}' (such as bcrypt hashes) are left untouched.
// Returns an error if a '${' sequence is unclosed or if the variable name is invalid.
func ExpandEnv(raw []byte) ([]byte, error) {
	expanded, _, err := expandEnvString(string(raw))
	if err != nil {
		return nil, err
	}
	return []byte(expanded), nil
}

// expandEnvString substitutes ${VAR}, ${VAR:-default}, and $${VAR} escapes,
// returning the names of unset variables that had no default.
func expandEnvString(s string) (string, []string, error) {
	var buf strings.Builder
	buf.Grow(len(s))
	var unset []string

	i := 0
	for i < len(s) {
		if s[i] == '$' {
			// Escaped literal: $${VAR} -> ${VAR}
			if i+2 < len(s) && s[i+1] == '$' && s[i+2] == '{' {
				buf.WriteString("${")
				i += 3
				continue
			}
			if i+1 < len(s) && s[i+1] == '{' {
				end := strings.IndexByte(s[i+2:], '}')
				if end == -1 {
					return "", nil, fmt.Errorf("unclosed environment variable substitution at index %d: %q", i, s[i:])
				}
				content := s[i+2 : i+2+end]

				varName := content
				defaultValue := ""
				hasDefault := false
				if sep := strings.Index(content, ":-"); sep != -1 {
					varName = content[:sep]
					defaultValue = content[sep+2:]
					hasDefault = true
				}

				if varName == "" || !validVarNameRegex.MatchString(varName) {
					return "", nil, fmt.Errorf("invalid environment variable name %q at index %d", varName, i)
				}

				val, found := os.LookupEnv(varName)
				switch {
				case hasDefault:
					if found && val != "" {
						buf.WriteString(val)
					} else {
						buf.WriteString(defaultValue)
					}
				case found:
					buf.WriteString(val)
				default:
					unset = append(unset, varName)
				}

				i += 2 + end + 1
				continue
			}
		}

		buf.WriteByte(s[i])
		i++
	}

	return buf.String(), unset, nil
}
