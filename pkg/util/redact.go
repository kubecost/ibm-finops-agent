package util

import (
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// quotedURL matches a double-quoted string that starts with a URL scheme, which is how *url.Error
// prints the URL of a failed request. Backslash escapes are allowed inside, so a quote character in
// the URL does not end the match early.
var quotedURL = regexp.MustCompile(`"[A-Za-z][A-Za-z0-9+.-]*://(?:[^"\\]|\\.)*"`)

// bareURL matches an unquoted URL: a scheme followed by everything up to the next space or quote.
var bareURL = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s"']+`)

// RedactURLError returns err with the query string and user info removed from every URL in its
// message, leaving the operation, scheme, host, path and the underlying error text.
//
// Go's *url.Error prints the full request URL, so the error from a failed request to a presigned or
// keyed URL carries the secret that sits in its query. Use this on any such error before it is logged
// or returned to a caller that may log it.
//
// The returned error keeps err in its chain, so errors.Is and errors.As still see the original. An
// error whose message holds nothing to redact is returned as is, and nil stays nil.
//
// A URL in the text of a message is recognised by its scheme. A URL without one is only redacted
// when its *url.Error is still in the chain.
func RedactURLError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := redactURLsIn(err, msg)
	if redacted == msg {
		return err
	}
	return &redactedError{msg: redacted, err: err}
}

// redactedError carries the message of an error with its URLs redacted, and the original error for
// errors.Is and errors.As.
type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

func redactURLsIn(err error, msg string) string {
	// An error built with %w still has its *url.Error in the chain. Swap the URL that it printed for
	// the redacted one, which keeps whatever context was wrapped around it.
	if urlErr, ok := errors.AsType[*url.Error](err); ok && urlErr.URL != "" {
		if short := redactURL(urlErr.URL); short != urlErr.URL {
			msg = strings.ReplaceAll(msg, strconv.Quote(urlErr.URL), strconv.Quote(short))
		}
	}

	// An error flattened with %v or %s has no chain left to search, so redact by pattern.
	msg = quotedURL.ReplaceAllStringFunc(msg, func(quoted string) string {
		return `"` + redactURL(quoted[1:len(quoted)-1]) + `"`
	})
	return bareURL.ReplaceAllStringFunc(msg, redactURL)
}

// redactURL returns rawURL without its query and user info. It works on the text, so it also handles
// a URL that net/url could not parse, which is the case when a parse error carries it.
func redactURL(rawURL string) string {
	if i := strings.IndexByte(rawURL, '?'); i >= 0 {
		rawURL = rawURL[:i]
	}
	scheme, rest, ok := strings.Cut(rawURL, "://")
	if !ok {
		return rawURL
	}
	authority, path, hasPath := strings.Cut(rest, "/")
	if i := strings.LastIndexByte(authority, '@'); i >= 0 {
		authority = authority[i+1:]
	}
	if !hasPath {
		return scheme + "://" + authority
	}
	return scheme + "://" + authority + "/" + path
}
