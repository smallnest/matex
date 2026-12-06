package httpclient

import (
	"bytes"
	"context"
	"net/url"

	"github.com/smallnest/matex/pkg/core/task"
)

// defaultClient backs the package-level helpers. It has no base URL, so
// only absolute URLs work through it.
var defaultClient = New(Config{})

// Get starts a GET on the default client.
func Get(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Get(ctx, u, args...)
}

// Post starts a POST on the default client.
func Post(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Post(ctx, u, args...)
}

// Put starts a PUT on the default client.
func Put(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Put(ctx, u, args...)
}

// Patch starts a PATCH on the default client.
func Patch(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Patch(ctx, u, args...)
}

// Delete starts a DELETE on the default client.
func Delete(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Delete(ctx, u, args...)
}

// Do sends a request on the default client. The default client has no base URL
// and no credentials; use a New client for an API.
func Do(ctx context.Context, method, u string, body any) (*Response, error) {
	r := defaultClient.Req(ctx, method, u)
	switch b := body.(type) {
	case nil:
	case url.Values:
		r.FormValues(b)
	case []byte:
		r.Body(bytes.NewReader(b))
	default:
		r.JSONBody(b)
	}
	return r.Do()
}

// Pool runs the requests concurrently and returns the first error. Each
// function gets the caller's context; when one fails the rest are
// cancelled and the HTTP calls in flight stop. Use it when a page needs
// several upstream calls and their results are independent:
//
//	err := httpclient.Pool(ctx,
//		func(ctx context.Context) (err error) { user, err = users.Get(ctx); return },
//		func(ctx context.Context) (err error) { team, err = teams.Get(ctx); return },
//	)
func Pool(ctx context.Context, reqs ...func(ctx context.Context) error) error {
	fns := make([]task.Func, len(reqs))
	for i, f := range reqs {
		fns[i] = f
	}
	return task.Run(ctx, fns...)
}
