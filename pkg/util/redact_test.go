package util

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// closedPortURL returns a URL on a local port that nothing listens on, so a request to it fails
// at dial time without leaving the machine.
func closedPortURL(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return "http://" + addr
}

func TestRedactURLErrorNil(t *testing.T) {
	if got := RedactURLError(nil); got != nil {
		t.Fatalf("RedactURLError(nil) = %v, want nil", got)
	}
}

func TestRedactURLErrorLeavesOtherErrorsAlone(t *testing.T) {
	for name, err := range map[string]error{
		"plain error":           errors.New("connection refused"),
		"wrapped plain error":   fmt.Errorf("upload: %w", errors.New("disk full")),
		"url without a query":   fmt.Errorf("Get %q: dial tcp: refused", "https://example.com/v1/items"),
		"url error without one": &url.Error{Op: "Get", URL: "https://example.com/v1/items", Err: errors.New("EOF")},
		"host and port text":    errors.New("dial tcp 10.0.0.1:443: i/o timeout"),
		"link with a fragment":  errors.New("see https://example.com/docs/troubleshooting#proxies for help"),
	} {
		t.Run(name, func(t *testing.T) {
			if got := RedactURLError(err); got != err {
				t.Fatalf("error was replaced: got %q, want the original %q", got, err)
			}
		})
	}
}

// A request that fails in the HTTP client returns a *url.Error holding the whole request URL.
func TestRedactURLErrorRealRequestFailure(t *testing.T) {
	base := closedPortURL(t)

	for name, tc := range map[string]struct{ path, query string }{
		"keyed pricing URL": {"/v1/services/skus", "currencyCode=USD&key=secret"},
		"presigned URL":     {"/bucket/obj", "X-Amz-Credential=AKIDsecret&X-Amz-Signature=secret&X-Amz-Security-Token=secret"},
	} {
		t.Run(name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPut, base+tc.path+"?"+tc.query, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = http.DefaultClient.Do(req)
			if err == nil {
				t.Fatal("expected the request to fail")
			}
			if !strings.Contains(err.Error(), tc.query) {
				t.Fatalf("test premise broken: the client error no longer carries the query: %v", err)
			}

			got := RedactURLError(err)

			// the same message with only the query gone: operation, scheme, host, path and cause
			want := strings.Replace(err.Error(), strconv.Quote(base+tc.path+"?"+tc.query), strconv.Quote(base+tc.path), 1)
			if got.Error() != want {
				t.Errorf("message = %q, want %q", got.Error(), want)
			}
			if strings.Contains(got.Error(), "secret") || strings.Contains(got.Error(), "?") {
				t.Errorf("query is still in the message: %s", got)
			}
			// the original stays in the chain for callers that inspect it
			if !errors.Is(got, syscall.ECONNREFUSED) {
				t.Error("errors.Is no longer sees the underlying error")
			}
			var urlErr *url.Error
			if !errors.As(got, &urlErr) || urlErr.Op != "Put" {
				t.Error("errors.As no longer finds the *url.Error")
			}
		})
	}
}

func TestRedactURLErrorWrappedWithW(t *testing.T) {
	urlErr := &url.Error{Op: "Get", URL: "http://127.0.0.1:1/acct/c?restype=container&sig=secret", Err: errors.New("dial tcp: refused")}
	wrapped := fmt.Errorf("failed to create bucket storage: %w", fmt.Errorf("create AZURE client: %w", urlErr))

	if _, ok := errors.AsType[*url.Error](wrapped); !ok {
		t.Fatal("test premise broken: errors.As should find the *url.Error through %w")
	}

	got := RedactURLError(wrapped)

	want := `failed to create bucket storage: create AZURE client: Get "http://127.0.0.1:1/acct/c": dial tcp: refused`
	if got.Error() != want {
		t.Errorf("message = %q, want %q", got.Error(), want)
	}
	if !errors.Is(got, urlErr) {
		t.Error("the original error is no longer in the chain")
	}
}

// Wrapping with %v or %s keeps the text and drops the chain, so only the message can be redacted.
func TestRedactURLErrorWrappedWithV(t *testing.T) {
	urlErr := &url.Error{Op: "Get", URL: "http://127.0.0.1:1/acct/c?restype=container&sig=secret", Err: errors.New("dial tcp: refused")}

	for name, wrapped := range map[string]error{
		"%v": fmt.Errorf("failed to create bucket storage: %v", urlErr),
		"%s": fmt.Errorf("failed to create bucket storage: %s", urlErr),
	} {
		t.Run(name, func(t *testing.T) {
			if _, ok := errors.AsType[*url.Error](wrapped); ok {
				t.Fatal("test premise broken: the *url.Error should not be reachable")
			}

			got := RedactURLError(wrapped)

			want := `failed to create bucket storage: Get "http://127.0.0.1:1/acct/c": dial tcp: refused`
			if got.Error() != want {
				t.Errorf("message = %q, want %q", got.Error(), want)
			}
		})
	}
}

// Messages that reach the helper as plain text, from errors that were flattened or built by hand.
func TestRedactURLErrorMessages(t *testing.T) {
	for name, tc := range map[string]struct{ msg, want string }{
		"quoted URL": {
			`Get "https://h.example/p?key=secret": EOF`,
			`Get "https://h.example/p": EOF`,
		},
		"quoted URL with no path": {
			`Get "https://h.example?key=secret": EOF`,
			`Get "https://h.example": EOF`,
		},
		"two URLs in one message": {
			`Get "http://a.example/x?k=secret1": Get "http://b.example/y?k=secret2": EOF`,
			`Get "http://a.example/x": Get "http://b.example/y": EOF`,
		},
		"escaped quote inside the query": {
			`Get "http://h.example/p?x=\"y\"&sig=secret": EOF`,
			`Get "http://h.example/p": EOF`,
		},
		"space inside the query": {
			`Get "http://h.example/p?x=a b&sig=secret": EOF`,
			`Get "http://h.example/p": EOF`,
		},
		"escaped control byte": {
			`parse "http://h.example/p?sig=secret\x7f": net/url: invalid control character in URL`,
			`parse "http://h.example/p": net/url: invalid control character in URL`,
		},
		"user info": {
			`Get "https://user:secret@h.example:8443/p": EOF`,
			`Get "https://h.example:8443/p": EOF`,
		},
		"user info and query": {
			`Get "https://user:secret@h.example/p?sig=secret": EOF`,
			`Get "https://h.example/p": EOF`,
		},
		"unquoted URL": {
			`upload to https://h.example/p?sig=secret failed: EOF`,
			`upload to https://h.example/p failed: EOF`,
		},
		"unquoted URL at the end": {
			`unable to reach https://h.example/p?sig=secret`,
			`unable to reach https://h.example/p`,
		},
		"URL in single quotes": {
			`unable to reach 'https://h.example/p?sig=secret'`,
			`unable to reach 'https://h.example/p'`,
		},
		"other schemes": {
			`open "s3://bucket/key?versionId=secret": denied`,
			`open "s3://bucket/key": denied`,
		},
		"fragment ahead of the query is kept": {
			`Get "https://h.example/docs#proxies?sig=secret": EOF`,
			`Get "https://h.example/docs#proxies": EOF`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := RedactURLError(errors.New(tc.msg)).Error()
			if got != tc.want {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
			if strings.Contains(got, "secret") {
				t.Errorf("secret still in the message: %q", got)
			}
		})
	}
}

// The URL held by a *url.Error found in the chain is redacted exactly, even when it is not the shape
// of an absolute URL, and whatever was wrapped around it is kept.
func TestRedactURLErrorURLErrorFields(t *testing.T) {
	noScheme := &url.Error{Op: "Get", URL: "h.example/p?key=secret", Err: errors.New("unsupported protocol scheme")}

	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"no scheme": {
			noScheme,
			`Get "h.example/p": unsupported protocol scheme`,
		},
		"query only": {
			&url.Error{Op: "Get", URL: "/p?key=secret", Err: errors.New("unsupported protocol scheme")},
			`Get "/p": unsupported protocol scheme`,
		},
		"wrapped with %w": {
			fmt.Errorf("download pricing data: %w", noScheme),
			`download pricing data: Get "h.example/p": unsupported protocol scheme`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := RedactURLError(tc.err).Error()
			if got != tc.want {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

// http.NewRequest returns a parse error that carries the raw URL, query included.
func TestRedactURLErrorParseError(t *testing.T) {
	_, err := http.NewRequest(http.MethodPut, "https://bucket.example/obj?X-Amz-Signature=secret\x7f", nil)
	if err == nil || !strings.Contains(err.Error(), "secret") {
		t.Fatalf("test premise broken: expected a parse error carrying the URL, got %v", err)
	}

	got := RedactURLError(err).Error()

	want := `parse "https://bucket.example/obj": net/url: invalid control character in URL`
	if got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}

func TestRedactURLErrorIsIdempotent(t *testing.T) {
	once := RedactURLError(errors.New(`Get "https://h.example/p?sig=secret": EOF`))
	if twice := RedactURLError(once); twice != once {
		t.Errorf("second pass replaced the error: %q", twice)
	}
}
