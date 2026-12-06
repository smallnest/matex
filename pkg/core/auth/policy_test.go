package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/smallnest/matex/pkg/core/errs"
)

func caller(scopes []string, roles []string) context.Context {
	return WithPrincipal(context.Background(), &Principal{Subject: "u1", Scopes: scopes, Roles: roles})
}

func kindOf(t *testing.T, err error) errs.Kind {
	t.Helper()
	if err == nil {
		return 0
	}
	return errs.KindOf(err)
}

func TestAuthorizeFailsClosed(t *testing.T) {
	if got := kindOf(t, Authorize(context.Background(), Allow())); got != errs.KindUnauthorized {
		t.Fatalf("anonymous = %v, want Unauthorized", got)
	}
	if got := kindOf(t, Authorize(caller(nil, nil), nil)); got != errs.KindForbidden {
		t.Fatalf("nil policy = %v, want Forbidden", got)
	}
	if err := Authorize(caller(nil, nil), Allow()); err != nil {
		t.Fatalf("Allow denied an authenticated caller: %v", err)
	}
}

func TestDenyCarriesItsMessage(t *testing.T) {
	err := Authorize(caller(nil, nil), Deny("order is locked"))
	if err == nil {
		t.Fatal("Deny allowed")
	}
	if _, code, msg := errs.Status(err); code != CodeForbidden || msg != "order is locked" {
		t.Fatalf("status = (%d, %q), want (40301, order is locked)", code, msg)
	}
}

func TestAllAndAny(t *testing.T) {
	ctx := caller([]string{"orders:read"}, []string{"member", "billing"})
	readOnly := All(RequireScopePolicy("orders:read"), RequireAnyRolePolicy("member", "admin"))
	if err := Authorize(ctx, readOnly); err != nil {
		t.Fatalf("All denied a caller with both: %v", err)
	}
	if err := Authorize(ctx, RequireRolePolicy("member", "billing")); err != nil {
		t.Fatalf("RequireRolePolicy denied caller carrying all roles: %v", err)
	}
	if kindOf(t, Authorize(ctx, RequireRolePolicy("member", "admin"))) != errs.KindForbidden {
		t.Fatal("RequireRolePolicy allowed caller missing one role")
	}

	admin := RequireRolePolicy("admin")
	if err := Authorize(ctx, Any(admin, readOnly)); err != nil {
		t.Fatalf("Any denied a caller allowed by one policy: %v", err)
	}

	none := Any(RequireRolePolicy("admin"), RequireScopePolicy("orders:write"))
	err := Authorize(ctx, none)
	if kindOf(t, err) != errs.KindForbidden {
		t.Fatalf("Any with no match = %v, want Forbidden", err)
	}
	if got := kindOf(t, Authorize(caller(nil, nil), Any())); got != errs.KindForbidden {
		t.Fatalf("empty Any = %v, want Forbidden", got)
	}
	if got := kindOf(t, Authorize(ctx, All(Allow(), nil))); got != errs.KindForbidden {
		t.Fatalf("All with nil = %v, want Forbidden", got)
	}
	if err := Authorize(ctx, Any(nil, Allow())); err != nil {
		t.Fatalf("Any with nil + Allow = %v, want nil", err)
	}
	if got := kindOf(t, Authorize(ctx, Any(nil))); got != errs.KindForbidden {
		t.Fatalf("Any with nil only = %v, want Forbidden", got)
	}
}

func TestOwnershipPolicy(t *testing.T) {
	type order struct{ owner string }
	canUpdate := func(o order) Policy {
		return func(_ context.Context, p *Principal) error {
			if p.Subject == o.owner {
				return nil
			}
			return errs.NotFound(40401, "order not found")
		}
	}
	owner := WithPrincipal(context.Background(), &Principal{Subject: "alice"})
	if err := Authorize(owner, canUpdate(order{"alice"})); err != nil {
		t.Fatalf("the owner was denied: %v", err)
	}
	// Someone else gets 404: the order's existence is not disclosed.
	err := Authorize(owner, canUpdate(order{"bob"}))
	if kindOf(t, err) != errs.KindNotFound {
		t.Fatalf("a stranger = %v, want NotFound", err)
	}
}

func TestPolicyMiddleware(t *testing.T) {
	var reached bool
	h := Middleware(RequireScopePolicy("orders:write"))(func(context.Context, *http.Request) (any, error) {
		reached = true
		return "ok", nil
	})

	_, err := h(caller([]string{"orders:read"}, nil), httptest.NewRequest(http.MethodPost, "/", nil))
	if kindOf(t, err) != errs.KindForbidden {
		t.Fatalf("missing scope = %v, want Forbidden", err)
	}
	if reached {
		t.Fatal("the handler ran for a denied caller")
	}

	data, err := h(caller([]string{"orders:write"}, nil), httptest.NewRequest(http.MethodPost, "/", nil))
	if err != nil || data != "ok" {
		t.Fatalf("allowed caller = (%v, %v)", data, err)
	}
}
