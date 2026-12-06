package httpclient

import (
	"bytes"
	"fmt"
	"net/http"
	"net/url"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

// Response is a successful (2xx) reply with its body already read.
type Response struct {
	// Status is the HTTP status code.
	Status int
	// Header is the response header.
	Header http.Header
	// Body is the whole response body.
	Body []byte
	// URL is the request URL, for logs and error messages.
	URL *url.URL
	// RequestID is the X-Request-ID the server echoed, when it did.
	RequestID string
}

// Text returns the body as a string.
func (r *Response) Text() string { return string(r.Body) }

// JSON decodes the body into v. An empty body decodes to no-op.
func (r *Response) JSON(v any) error { return r.decode(v) }

func (r *Response) decode(v any) error {
	if v == nil || len(bytes.TrimSpace(r.Body)) == 0 {
		return nil
	}
	if err := jsonx.Unmarshal(r.Body, v); err != nil {
		u := ""
		if r.URL != nil {
			u = r.URL.Redacted()
		}
		return fmt.Errorf("httpclient: decode %s body: %w", u, err)
	}
	return nil
}
