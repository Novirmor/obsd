package config

import (
	"net/url"
	"regexp"
	"strings"
)

// Redacted replaces secret values in printed configuration and logs.
const Redacted = "<redacted>"

// libpq keyword/value form: password=secret, password = 'quoted \' value'.
var dsnPassword = regexp.MustCompile(`(?i)(\bpassword\s*=\s*)('(?:[^'\\]|\\.)*'|[^\s']\S*)`)

// RedactDSN hides the password in a catalog DSN. It handles libpq
// keyword/value strings (password=...) and postgres:// URIs
// (user:password@host, ?password=...). Other DSNs (file paths) are
// returned unchanged.
func RedactDSN(dsn string) string {
	out := dsnPassword.ReplaceAllString(dsn, "${1}"+Redacted)
	for _, scheme := range []string{"postgres://", "postgresql://"} {
		i := strings.Index(strings.ToLower(out), scheme)
		if i < 0 {
			continue
		}
		end := len(out)
		if j := strings.IndexAny(out[i:], " \t'"); j >= 0 {
			end = i + j
		}
		u, err := url.Parse(out[i:end])
		if err != nil {
			continue
		}
		if _, ok := u.User.Password(); ok {
			u.User = url.UserPassword(u.User.Username(), Redacted)
		}
		if q := u.Query(); q.Has("password") {
			q.Set("password", Redacted)
			u.RawQuery = q.Encode()
		}
		out = out[:i] + strings.ReplaceAll(u.String(), url.QueryEscape(Redacted), Redacted) + out[end:]
	}
	return out
}
