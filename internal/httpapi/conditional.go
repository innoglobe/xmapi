package httpapi

import (
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/innoglobe/xmapi/internal/company"
)

// etag returns the entity tag of a version of a company.
func etag(version int64) string { return `"` + strconv.FormatInt(version, 10) + `"` }

// ifMatch reads the If-Match header: change the company only if it still has one
// of these versions.
func ifMatch(h http.Header) (company.Precondition, error) {
	tags, isAny, err := entityTags(h, "If-Match")
	if err != nil || len(tags) == 0 && !isAny {
		return company.Precondition{}, err
	}
	p := company.Precondition{Set: true, Any: isAny}
	for _, tag := range tags {
		// A weak tag never matches here, and neither does one that is not ours.
		version, err := strconv.ParseInt(strings.Trim(tag, `"`), 10, 64)
		if err == nil && etag(version) == tag {
			p.Versions = append(p.Versions, version)
		}
	}
	return p, nil
}

// notModified reads the If-None-Match header: send the company only if it has
// none of these versions. Weak tags count here.
func notModified(h http.Header, version int64) (bool, error) {
	tags, isAny, err := entityTags(h, "If-None-Match")
	if err != nil {
		return false, err
	}
	return isAny || slices.ContainsFunc(tags, func(tag string) bool {
		return strings.TrimPrefix(tag, "W/") == etag(version)
	}), nil
}

// entityTags splits a header into its tags, such as "1" or W/"1", with their
// quotes. isAny is true if the header is *, which stands for every version.
func entityTags(h http.Header, name string) (tags []string, isAny bool, err error) {
	values := h.Values(name)
	if len(values) == 0 {
		return nil, false, nil
	}
	rest := strings.Join(values, ",")
	if strings.Trim(rest, " \t") == "*" {
		return nil, true, nil
	}
	malformed := malformedProblem("The header " + name + ` must be * or a list of entity tags such as "1".`)
	for {
		rest = strings.TrimLeft(rest, " \t,") // a list may have empty elements
		if rest == "" {
			break
		}
		start := 0
		if strings.HasPrefix(rest, "W/") {
			start = len("W/")
		}
		if start == len(rest) || rest[start] != '"' {
			return nil, false, malformed
		}
		length := strings.IndexByte(rest[start+1:], '"')
		if length < 0 {
			return nil, false, malformed
		}
		end := start + 1 + length + 1
		tag := rest[:end]
		rest = strings.TrimLeft(rest[end:], " \t")
		if strings.ContainsAny(tag, " \t") || rest != "" && rest[0] != ',' {
			return nil, false, malformed
		}
		tags = append(tags, tag)
	}
	if len(tags) == 0 {
		return nil, false, malformed
	}
	return tags, false, nil
}
