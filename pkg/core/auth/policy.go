package auth

import (
	"context"
	"net/http"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/httpx"
)

// Policy is authorization: whether this caller may perform this action on
// this thing. Authentication (who is calling) happens in the middleware;
// a policy decides what that identity may do.
//
// A policy is a plain function on the domain object, written next to the
// object's operations, so the rule and the thing it protects stay
// together:
//
//	// domain/orders/policy.go
//	func CanUpdateOrder(o *Order) auth.Policy {
//		return func(ctx context.Context, p *auth.Principal) error {
//			if p.HasRole("admin") || p.Subject == o.OwnerID {
//				return nil
//			}
//			// 404, not 403: another tenant must not learn the order exists.
//			return errs.NotFound(40401, "order %d not found", o.ID)
//		}
//	}
//
//	// handler
//	if err := auth.Authorize(ctx, CanUpdateOrder(o)); err != nil {
//		return nil, err
//	}
//
// Returning nil allows. Any error denies, and its errs kind becomes the
// HTTP response: errs.Forbidden for "you may not", errs.NotFound when the
// existence itself is private. A policy that runs without an authenticated
// principal denies with 401.
type Policy func(ctx context.Context, p *Principal) error

// Allow is a policy that permits everyone who is authenticated.
func Allow() Policy {
	return func(context.Context, *Principal) error { return nil }
}

// Deny is a policy that refuses with a custom message (403).
func Deny(msg string) Policy {
	return func(context.Context, *Principal) error { return errs.Forbidden(CodeForbidden, "%s", msg) }
}

// All combines policies: every one must allow. A nil policy denies with 403.
func All(ps ...Policy) Policy {
	return func(ctx context.Context, p *Principal) error {
		for _, policy := range ps {
			if policy == nil {
				return errs.Forbidden(CodeForbidden, "forbidden")
			}
			if err := policy(ctx, p); err != nil {
				return err
			}
		}
		return nil
	}
}

// Any permits if at least one policy allows; otherwise it returns the last
// denial, which is the most specific one a chain of fallbacks produces.
func Any(ps ...Policy) Policy {
	return func(ctx context.Context, p *Principal) error {
		var last error
		for _, policy := range ps {
			if policy == nil {
				last = errs.Forbidden(CodeForbidden, "forbidden")
				continue
			}
			if err := policy(ctx, p); err == nil {
				return nil
			} else {
				last = err
			}
		}
		if last == nil {
			return errs.Forbidden(CodeForbidden, "forbidden")
		}
		return last
	}
}

// RequireScopePolicy allows principals carrying every scope.
func RequireScopePolicy(scopes ...string) Policy {
	return func(_ context.Context, p *Principal) error {
		for _, s := range scopes {
			if !p.HasScope(s) {
				return errs.Forbidden(CodeForbidden, "missing scope %q", s)
			}
		}
		return nil
	}
}

// RequireRolePolicy allows principals carrying every listed role.
func RequireRolePolicy(roles ...string) Policy {
	return func(_ context.Context, p *Principal) error {
		for _, r := range roles {
			if !p.HasRole(r) {
				return errs.Forbidden(CodeForbidden, "missing role %q", r)
			}
		}
		return nil
	}
}

// RequireAnyRolePolicy allows principals carrying at least one listed role.
func RequireAnyRolePolicy(roles ...string) Policy {
	return func(_ context.Context, p *Principal) error {
		if !p.HasAnyRole(roles...) {
			return errs.Forbidden(CodeForbidden, "requires one of roles %v", roles)
		}
		return nil
	}
}

// Authorize evaluates policy for the caller on ctx. A missing principal
// denies with 401 rather than panicking: a route that forgot the auth
// middleware fails closed.
func Authorize(ctx context.Context, policy Policy) error {
	p, ok := FromContext(ctx)
	if !ok || p == nil {
		return errs.Unauthorized(CodeUnauthorized, "no authenticated principal")
	}
	if policy == nil {
		return errs.Forbidden(CodeForbidden, "forbidden")
	}
	return policy(ctx, p)
}

// Middleware runs policy for the caller on ctx. It is the same check as
// Authorize, for routes where the caller is read from a header (scopes,
// roles) instead of a domain object.
func Middleware(policy Policy) httpx.Middleware {
	return func(next httpx.HandlerFunc) httpx.HandlerFunc {
		return func(ctx context.Context, r *http.Request) (any, error) {
			if err := Authorize(ctx, policy); err != nil {
				return nil, err
			}
			return next(ctx, r)
		}
	}
}
