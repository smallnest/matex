package validate_test

import (
	"context"
	"errors"
	"math"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
	. "github.com/smallnest/matex/pkg/core/validate"
)

func detailsOf(t *testing.T, err error) (*errs.Error, map[string][]string) {
	t.Helper()
	var e *errs.Error
	if !errors.As(err, &e) {
		t.Fatalf("want *errs.Error, got %v", err)
	}
	m, _ := e.Details.(map[string][]string)
	return e, m
}

func mustPass[T any](t *testing.T, body string) *T {
	t.Helper()
	got, err := BindJSON[T](strings.NewReader(body))
	if err != nil {
		t.Fatalf("want pass, got %v", err)
	}
	return got
}

func eqStr(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sameFields(got, want map[string][]string) bool {
	if len(got) != len(want) {
		return false
	}
	for k, w := range want {
		g, ok := got[k]
		if !ok || !eqStr(g, w) {
			return false
		}
	}
	return true
}

func mustFail[T any](t *testing.T, body string, want map[string][]string) {
	t.Helper()
	_, err := BindJSON[T](strings.NewReader(body))
	e, got := detailsOf(t, err)
	if e.Kind != errs.KindUnprocessable || e.Code != 42200 {
		t.Fatalf("want 422/42200, got %v/%d", e.Kind, e.Code)
	}
	if !sameFields(got, want) {
		t.Fatalf("details = %v, want %v", got, want)
	}
}

type Post struct {
	Title string  `json:"title"`
	Body  *string `json:"body"`
}

func (f *Post) Rules() Rules {
	return For(f,
		FieldOf(&f.Title, Required, Max(255)),
		FieldOf(&f.Body, Max(10000)),
	)
}

func TestBindPost(t *testing.T) {
	got := mustPass[Post](t, `{"title":"  Hi  ","body":"  y "}`)
	if got.Title != "Hi" || got.Body == nil || *got.Body != "y" {
		t.Errorf("got %+v %v", got.Title, *got.Body)
	}
	got = mustPass[Post](t, `{"title":"x"}`)
	if got.Body != nil {
		t.Errorf("absent body = %v, want nil", *got.Body)
	}
	mustPass[Post](t, `{"title":"x","extra":1}`)

	mustFail[Post](t, `{}`, map[string][]string{"title": {"The title field is required."}})
	mustFail[Post](t, `{"title":""}`, map[string][]string{"title": {"The title field is required."}})
	mustFail[Post](t, `{"title":"   "}`, map[string][]string{"title": {"The title field is required."}})
	mustFail[Post](t, `{"title":null}`, map[string][]string{"title": {"The title field is required."}})
	mustFail[Post](t, `{"title":5}`, map[string][]string{"title": {"The title field must be a string."}})
	mustFail[Post](t, `{"title":"`+strings.Repeat("a", 256)+`"}`,
		map[string][]string{"title": {"The title field must not be greater than 255 characters."}})
	mustFail[Post](t, `{"title":"x","body":"`+strings.Repeat("b", 10001)+`"}`,
		map[string][]string{"body": {"The body field must not be greater than 10000 characters."}})
	mustFail[Post](t, ``, map[string][]string{"title": {"The title field is required."}})
}

func TestErrorMessage(t *testing.T) {
	_, err := BindJSON[Post](strings.NewReader(`{"title":5}`))
	e, _ := detailsOf(t, err)
	if e.Msg != "The title field must be a string." {
		t.Fatalf("err = %v", err)
	}
	_, err = BindJSON[Pair](strings.NewReader(`{}`))
	e2, _ := detailsOf(t, err)
	if e2.Msg != "The a field is required. (and 1 more error)" {
		t.Fatalf("err = %v", err)
	}
}

type Pair struct {
	A string `json:"a"`
	B string `json:"b"`
}

func (f *Pair) Rules() Rules {
	return For(f, FieldOf(&f.A, Required), FieldOf(&f.B, Required))
}

func TestBindMalformed(t *testing.T) {
	tests := []struct{ body, msg string }{
		{`{"title":`, "malformed request body"},
		{`[]`, "request body must be a JSON object"},
		{`"x"`, "request body must be a JSON object"},
		{"\xff\xfe", "malformed request body"},
	}
	for _, tt := range tests {
		_, err := BindJSON[Post](strings.NewReader(tt.body))
		var e *errs.Error
		if !errors.As(err, &e) || e.Kind != errs.KindInvalidArgument || e.Msg != tt.msg {
			t.Errorf("%q: err = %v, want 400 %q", tt.body, err, tt.msg)
		}
	}
}

func TestBindFromRequest(t *testing.T) {
	r := httptest.NewRequest("POST", "/posts", strings.NewReader(`{"title":"x"}`))
	if got, err := Bind[Post](r); err != nil || got.Title != "x" {
		t.Fatalf("Bind: %v %v", got, err)
	}
	r = httptest.NewRequest("POST", "/posts", strings.NewReader(`{"title":""}`))
	if _, err := Bind[Post](r); err == nil {
		t.Fatal("Bind should refuse a blank title")
	}
	r = httptest.NewRequest("POST", "/posts", nil)
	r.Body = nil
	if _, err := Bind[Post](r); err == nil {
		t.Fatal("Bind with nil Body should treat as {} and fail Required")
	}
}

type Account struct {
	Name     string `json:"name"`
	Email    string `json:"email"`
	Password string `json:"password"`
	Confirm  string `json:"password_confirmation"`
	Age      int    `json:"age"`
	Score    *int   `json:"score"`
	Terms    bool   `json:"terms"`
	Avatar   string `json:"avatar"`
	Ref      string `json:"ref"`
	Homepage string `json:"homepage"`
	Code     string `json:"code"`
	Kind     string `json:"kind"`
	Since    string `json:"since"`
}

func (f *Account) Rules() Rules {
	return For(f,
		FieldOf(&f.Name, Required, Between(2, 10)),
		FieldOf(&f.Email, Required, Email),
		FieldOf(&f.Password, Required, Min(8), Same[string]("Confirm")),
		FieldOf(&f.Confirm, Required),
		FieldOf(&f.Age, Required, Min(18), Max(120)),
		FieldOf(&f.Score, Min(0), Max(100)),
		FieldOf(&f.Terms, Required),
		FieldOf(&f.Avatar, URL),
		FieldOf(&f.Ref, UUID),
		FieldOf(&f.Homepage, Regexp(regexp.MustCompile(`^https://`), "The homepage field must use https.")),
		FieldOf(&f.Code, Digits(4)),
		FieldOf(&f.Kind, InValues("a", "b")),
		FieldOf(&f.Since, Date),
	)
}

var validAccount = map[string]any{
	"name": "Ann", "email": "ann@example.com", "password": "secret12", "password_confirmation": "secret12",
	"age": 30, "terms": true, "avatar": "https://x.io/a.png", "ref": "123e4567-e89b-12d3-a456-426614174000",
	"homepage": "https://x.io", "code": "0042", "kind": "a", "since": "2026-02-28",
}

func signupJSON(t *testing.T, changes map[string]any) string {
	t.Helper()
	m := map[string]any{}
	for k, v := range validAccount {
		m[k] = v
	}
	for k, v := range changes {
		if v == nil {
			delete(m, k)
			continue
		}
		m[k] = v
	}
	b, err := jsonx.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestTypeMismatchPreservesSiblings(t *testing.T) {
	tests := []struct {
		changes    map[string]any
		field, msg string
	}{
		{map[string]any{"name": 5}, "name", "The name field must be a string."},
		{map[string]any{"age": "18"}, "age", "The age field must be an integer."},
		{map[string]any{"age": 1.5}, "age", "The age field must be an integer."},
		{map[string]any{"name": map[string]any{"a": 1}}, "name", "The name field must be a string."},
		{map[string]any{"age": map[string]any{}}, "age", "The age field must be an integer."},
		{map[string]any{"terms": []any{}}, "terms", "The terms field must be true or false."},
		{map[string]any{"score": "x"}, "score", "The score field must be an integer."},
		{map[string]any{"name": []any{"a"}}, "name", "The name field must be a string."},
	}
	for _, tt := range tests {
		t.Run(tt.field+"/"+tt.msg, func(t *testing.T) {
			mustFail[Account](t, signupJSON(t, tt.changes), map[string][]string{tt.field: {tt.msg}})
		})
	}
	// Valid siblings (including fields after the mismatched one) still pass.
	mustPass[Account](t, signupJSON(t, nil))
}

func TestOptionalFields(t *testing.T) {
	mustPass[Account](t, signupJSON(t, map[string]any{"score": nil, "avatar": nil}))
	mustPass[Account](t, signupJSON(t, map[string]any{"avatar": "  "}))
	got := mustPass[Account](t, signupJSON(t, map[string]any{"score": 90}))
	if got.Score == nil || *got.Score != 90 {
		t.Errorf("Score = %v", got.Score)
	}
}

func TestBailOnOmittedOptionalInt(t *testing.T) {
	type opt struct {
		Count int `json:"count"`
	}
	// Bail must not force an omitted optional int to run Min(5).
	f := func(r *opt) Rules { return For(r, FieldOf(&r.Count, Bail, Min(5))) }
	_ = f
	mustPass[optNoReq](t, `{}`)
	mustFail[optNoReq](t, `{"count":2}`, map[string][]string{"count": {"The count field must be at least 5."}})
}

type optNoReq struct {
	Count int `json:"count"`
}

func (f *optNoReq) Rules() Rules {
	return For(f, FieldOf(&f.Count, Bail, Min(5)))
}

func TestMultipleErrorsInOrder(t *testing.T) {
	_, err := BindJSON[Account](strings.NewReader(`{"age":30}`))
	e, d := detailsOf(t, err)
	want := []string{"name", "email", "password", "password_confirmation"}
	if len(d) != len(want) {
		t.Fatalf("details = %v", d)
	}
	for _, f := range want {
		if len(d[f]) != 1 {
			t.Errorf("missing %s in %v", f, d)
		}
	}
	if e.Msg != "The name field is required. (and 3 more errors)" {
		t.Errorf("Msg = %q", e.Msg)
	}
}

type BailForm struct {
	Slug string   `json:"slug"`
	Tags []string `json:"tags"`
	Note string   `json:"note"`
}

var customCalls int

func custom(context.Context, any) error {
	customCalls++
	return nil
}

func (f *BailForm) Rules() Rules {
	return For(f,
		FieldOf(&f.Slug, Bail, Max(3), Func(custom)),
		FieldOf(&f.Tags, EachOf(Bail, Max(3))),
		FieldOf(&f.Note, Max(3), Func(custom)),
	)
}

func TestBail(t *testing.T) {
	customCalls = 0
	mustFail[BailForm](t, `{"slug":"toolong","tags":["ok","toolong","x"],"note":"toolong"}`, map[string][]string{
		"slug": {"The slug field must not be greater than 3 characters."},
		"tags": {"The tags field must not be greater than 3 characters."},
		"note": {"The note field must not be greater than 3 characters."},
	})
	if customCalls != 1 {
		t.Errorf("custom rule calls = %d, want 1", customCalls)
	}
}

func TestEachOfCollectsAllWithoutBail(t *testing.T) {
	type listForm struct {
		Tags []*string `json:"tags"`
	}
	// Checked via Validate directly below.
	s1, s2 := "toolong1", "toolong2"
	f := &struct {
		Tags []*string `json:"tags"`
	}{Tags: []*string{&s1, &s2}}
	_ = f
	_ = listForm{}

	// Without Bail, EachOf collects every failing element.
	e := &eachNoBail{Tags: []*string{&s1, &s2}}
	err := Validate(context.Background(), e)
	_, d := detailsOf(t, err)
	if len(d["tags"]) != 2 {
		t.Fatalf("tags messages = %v, want 2", d["tags"])
	}
}

type eachNoBail struct {
	Tags []*string `json:"tags"`
}

func (f *eachNoBail) Rules() Rules {
	return For(f, FieldOf(&f.Tags, EachOf(Max(3))))
}

type RequiredStops struct {
	V string `json:"v"`
}

func (f *RequiredStops) Rules() Rules {
	return For(f, FieldOf(&f.V, Required, Max(1), Email))
}

func TestRequiredStopsOtherRules(t *testing.T) {
	mustFail[RequiredStops](t, `{}`, map[string][]string{"v": {"The v field is required."}})
	mustFail[RequiredStops](t, `{"v":"toolong"}`, map[string][]string{
		"v": {"The v field must not be greater than 1 characters.", "The v field must be a valid email address."},
	})
}

type Transform struct {
	Email string   `json:"email" transform:"lowercase"`
	Code  string   `json:"code" transform:"uppercase"`
	Tags  []string `json:"tags" transform:"uppercase"`
	Short string   `json:"short" transform:"lowercase"`
}

func (f *Transform) Rules() Rules {
	return For(f,
		FieldOf(&f.Email, Required, Email),
		FieldOf(&f.Code, InValues("ABC")),
		FieldOf(&f.Tags, EachOf(InValues("A", "B"))),
		FieldOf(&f.Short, InValues("short", "toolong_")),
	)
}

type TransformCase struct {
	Code string `json:"code" transform:"uppercase"`
}

func (f *TransformCase) Rules() Rules {
	return For(f, FieldOf(&f.Code, InValues("abc")))
}

func TestTransform(t *testing.T) {
	got := mustPass[Transform](t, `{"email":" Ann@Example.COM ","code":" abc ","tags":["a","b"],"short":"Toolong_"}`)
	if got.Email != "ann@example.com" || got.Code != "ABC" || !reflect.DeepEqual(got.Tags, []string{"A", "B"}) || got.Short != "toolong_" {
		t.Errorf("got %+v", got)
	}
	mustFail[Transform](t, `{"email":"ann@example.com","code":"xyz","tags":["A"],"short":"Toolong_"}`, map[string][]string{
		"code": {"The selected code is invalid."},
	})
	mustFail[TransformCase](t, `{"code":"abc"}`, map[string][]string{
		"code": {"The selected code is invalid."},
	})
}

type Patch struct {
	Name Sometimes[string]  `json:"name"`
	Age  Sometimes[int]     `json:"age"`
	Bio  Sometimes[*string] `json:"bio"`
	Mail *string            `json:"mail"`
}

func (f *Patch) Rules() Rules {
	return For(f,
		FieldOf(&f.Name, Required, Max(5)),
		FieldOf(&f.Age, Required, Min(1)),
		FieldOf(&f.Bio, Required, Max(2)),
		FieldOf(&f.Mail, Required, Email),
	)
}

func TestSometimes(t *testing.T) {
	tests := []struct {
		name, body string
		fields     []string
	}{
		{"all absent skips required", `{"mail":"a@b.co"}`, nil},
		{"name blank fails", `{"mail":"a@b.co","name":""}`, []string{"name"}},
		{"name too long", `{"mail":"a@b.co","name":"Aaaaaa"}`, []string{"name"}},
		{"age zero present", `{"mail":"a@b.co","age":0}`, []string{"age"}},
		{"age null", `{"mail":"a@b.co","age":null}`, []string{"age"}},
		{"bio null", `{"mail":"a@b.co","bio":null}`, []string{"bio"}},
		{"bio too long", `{"mail":"a@b.co","bio":"abc"}`, []string{"bio"}},
		{"age type", `{"mail":"a@b.co","age":1.5}`, []string{"age"}},
		{"mail is not sometimes", `{}`, []string{"mail"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := BindJSON[Patch](strings.NewReader(tt.body))
			if tt.fields == nil {
				if err != nil {
					t.Fatalf("want pass, got %v", err)
				}
				return
			}
			_, d := detailsOf(t, err)
			for _, f := range tt.fields {
				if len(d[f]) == 0 {
					t.Errorf("missing error for %s in %v", f, d)
				}
			}
		})
	}
	got := mustPass[Patch](t, `{"mail":"a@b.co","name":"Ann","age":3,"bio":"hi"}`)
	if v, ok := got.Name.Get(); v != "Ann" || !ok {
		t.Errorf("Name = %v %v", v, ok)
	}
	if _, ok := got.Bio.Get(); !ok || got.Bio.Value == nil || *got.Bio.Value != "hi" {
		t.Errorf("Bio = %v", got.Bio)
	}
	b, _ := jsonx.Marshal(Sometimes[string]{Value: "ignored"})
	if string(b) != "null" {
		t.Errorf("absent Sometimes marshals as %s", b)
	}
}

type Nested struct {
	Title  string    `json:"title"`
	Author Author    `json:"author"`
	Items  []Item    `json:"items"`
	Owner  *Owner    `json:"owner"`
	Tags   []string  `json:"tags"`
	Deep   []Wrapper `json:"deep"`
}

type Author struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

func (a *Author) Rules() Rules {
	return For(a, FieldOf(&a.Name, Required), FieldOf(&a.Email, Email))
}

type Item struct {
	Name  string `json:"name"`
	Price int    `json:"price"`
}

func (i *Item) Rules() Rules {
	return For(i, FieldOf(&i.Name, Required), FieldOf(&i.Price, Min(1)))
}

type Owner struct {
	ID string `json:"id"`
}

func (o *Owner) Rules() Rules {
	return For(o, FieldOf(&o.ID, UUID))
}

type Wrapper struct {
	Author Author `json:"author"`
}

func (f *Nested) Rules() Rules {
	return For(f,
		FieldOf(&f.Title, Required),
		FieldOf(&f.Tags, EachOf(Max(3))),
	)
}

func TestNested(t *testing.T) {
	mustPass[Nested](t, `{"title":"t","author":{"name":"a","email":"a@b.co"},"owner":{"id":"123e4567-e89b-12d3-a456-426614174000"},"items":[]}`)
	mustPass[Nested](t, `{"title":"t","owner":null}`)
	mustFail[Nested](t, `{"title":"t","author":{"email":"bad"}}`, map[string][]string{
		"author.name":  {"The author.name field is required."},
		"author.email": {"The author.email field must be a valid email address."},
	})
	mustFail[Nested](t, `{"title":"t","items":[{"name":"a","price":1},{"price":0}]}`, map[string][]string{
		"items.1.name":  {"The items.1.name field is required."},
		"items.1.price": {"The items.1.price field must be at least 1."},
	})
	mustFail[Nested](t, `{"title":"t","owner":{"id":"x"}}`, map[string][]string{
		"owner.id": {"The owner.id field must be a valid UUID."},
	})
	mustFail[Nested](t, `{"title":"t","tags":["ok","toolong"]}`, map[string][]string{
		"tags": {"The tags field must not be greater than 3 characters."},
	})
	mustFail[Nested](t, `{"title":"t","deep":[{"author":{}}]}`, map[string][]string{
		"deep.0.author.name": {"The deep.0.author.name field is required."},
	})
	mustFail[Nested](t, `{"title":"t","items":[{"name":1}]}`, map[string][]string{
		"items.0.name": {"The items.0.name field must be a string."},
	})
	_, err := BindJSON[Nested](strings.NewReader(`{"title":"t","author":{}}`))
	e, _ := detailsOf(t, err)
	if e.Msg != "The author.name field is required." {
		t.Errorf("Msg = %q", e.Msg)
	}
}

type ResetPassword struct {
	Password string `json:"password"`
	Confirm  string `json:"confirm"`
}

func (r *ResetPassword) Rules() Rules {
	return For(r, FieldOf(&r.Password, Required), FieldOf(&r.Confirm, Required, Same[string]("Password")))
}

type NestedSameForm struct {
	Reset ResetPassword `json:"reset"`
}

func (f *NestedSameForm) Rules() Rules { return For(f) }

func TestNestedSame(t *testing.T) {
	mustPass[NestedSameForm](t, `{"reset":{"password":"abc","confirm":"abc"}}`)
	mustFail[NestedSameForm](t, `{"reset":{"password":"abc","confirm":"xyz"}}`, map[string][]string{
		"reset.confirm": {"The reset.confirm field must match password."},
	})
}

type PaymentForm struct {
	Method string `json:"method"`
	Card   string `json:"card"`
}

func (f *PaymentForm) Rules() Rules {
	return For(f,
		FieldOf(&f.Method, InValues("card", "cash")),
		FieldOf(&f.Card, RequiredIf("Method", "card")),
	)
}

func TestRequiredIf(t *testing.T) {
	mustPass[PaymentForm](t, `{}`)
	mustPass[PaymentForm](t, `{"method":"cash"}`)
	mustPass[PaymentForm](t, `{"method":"card","card":"4111"}`)
	mustFail[PaymentForm](t, `{"method":"card"}`, map[string][]string{
		"card": {"The card field is required."},
	})
}

type Custom struct {
	Name string `json:"name"`
}

func (f *Custom) Rules() Rules {
	return For(f, FieldOf(&f.Name, Required, Func(func(_ context.Context, v any) error {
		s := v.(string)
		switch {
		case s == "dbdown":
			return errs.Unavailable(50301, "lookup down")
		case !strings.HasPrefix(s, "ann"):
			return &Failure{Rule: "prefix", Message: "The :attribute field must start with ann."}
		case strings.HasSuffix(s, "@b.co"):
			return errors.New("The name field must be a company email.")
		}
		return nil
	})))
}

func TestCustomRule(t *testing.T) {
	mustFail[Custom](t, `{"name":"zzz"}`, map[string][]string{"name": {"The name field must start with ann."}})
	mustFail[Custom](t, `{"name":"ann@b.co"}`, map[string][]string{"name": {"The name field must be a company email."}})
	mustPass[Custom](t, `{"name":"ann"}`)
	_, err := BindJSON[Custom](strings.NewReader(`{"name":"dbdown"}`))
	var e *errs.Error
	if !errors.As(err, &e) || e.Kind != errs.KindUnavailable {
		t.Fatalf("want the rule's errs.Error, got %v", err)
	}
}

type Msg struct {
	Code string `json:"code"`
}

func (f *Msg) Rules() Rules {
	return For(f, FieldOf(&f.Code, WithMessage(Max(2), "Pick at most :max chars.")))
}

func TestWithMessagePreservesPlaceholders(t *testing.T) {
	mustFail[Msg](t, `{"code":"abcd"}`, map[string][]string{"code": {"Pick at most 2 chars."}})
}

type Stepped struct {
	Step string `json:"step"`
	Card string `json:"card"`
}

type stepKey struct{}

func (f *Stepped) Rules() Rules {
	return For(f,
		FieldOf(&f.Step, Required),
		FieldOf(&f.Card, When(func(ctx context.Context) bool {
			return ctx.Value(stepKey{}) == "card"
		}, Required)),
	)
}

func TestWhen(t *testing.T) {
	r := httptest.NewRequest("POST", "/", strings.NewReader(`{"step":"card"}`))
	r = r.WithContext(context.WithValue(r.Context(), stepKey{}, "card"))
	if _, err := Bind[Stepped](r); err == nil {
		t.Fatal("Bind should refuse the gated form")
	}
	if _, err := BindJSON[Stepped](strings.NewReader(`{"step":"card"}`)); err != nil {
		t.Errorf("condition false should skip: %v", err)
	}
	// Query also propagates r.Context() to When rules.
	qr := httptest.NewRequest("GET", "/?step=card", nil)
	qr = qr.WithContext(context.WithValue(qr.Context(), stepKey{}, "card"))
	if _, err := Query[Stepped](qr); err == nil {
		t.Fatal("Query should pass r.Context() to When")
	}
}

func TestValidateWithoutRequest(t *testing.T) {
	f := &Post{Title: "  ok "}
	if err := Validate(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	if f.Title != "ok" {
		t.Errorf("Validate should trim in place, got %q", f.Title)
	}
	f.Title = ""
	err := Validate(context.Background(), f)
	e, _ := detailsOf(t, err)
	if e.Msg != "The title field is required." {
		t.Fatalf("err = %v", err)
	}
}

type ListQuery struct {
	Page   int      `json:"page"`
	Q      string   `json:"q"`
	Tags   []string `json:"tags" query:"tag"`
	Active bool     `json:"active"`
	Min    float64  `json:"min"`
	N      int      `json:"n"`
	Name   string   `json:"name"`
}

func (f *ListQuery) Rules() Rules {
	return For(f,
		FieldOf(&f.Page, Min(1)),
		FieldOf(&f.Q, Max(20)),
		FieldOf(&f.Name, Required),
		FieldOf(&f.N, Min(0)),
	)
}

func TestQuery(t *testing.T) {
	got, err := Query[ListQuery](httptest.NewRequest("GET", "/items?page=2&q=hello+world&tag=a&tag=b&active=TRUE&min=1.5&n=3&name=Ann", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got.Page != 2 || got.Q != "hello world" || !reflect.DeepEqual(got.Tags, []string{"a", "b"}) || !got.Active || got.Min != 1.5 || got.N != 3 || got.Name != "Ann" {
		t.Errorf("got %+v", got)
	}
	_, err = Query[ListQuery](httptest.NewRequest("GET", "/?n=-3&name=x", nil))
	_, d := detailsOf(t, err)
	if !eqStr(d["n"], []string{"The n field must be at least 0."}) {
		t.Errorf("details = %v", d)
	}
	_, err = Query[ListQuery](httptest.NewRequest("GET", "/?n=abc&name=x", nil))
	_, d = detailsOf(t, err)
	if d["n"][0] != "The n field must be an integer." {
		t.Errorf("details = %v", d)
	}
}

func TestQueryOmittedRequired(t *testing.T) {
	got, err := Query[ListQuery](httptest.NewRequest("GET", "/?page=", nil))
	if got != nil {
		t.Fatalf("Query should return nil struct on validation error, got %+v", got)
	}
	_, d := detailsOf(t, err)
	if !sameFields(d, map[string][]string{"name": {"The name field is required."}}) {
		t.Errorf("details = %v", d)
	}
}

func TestQueryNested(t *testing.T) {
	_, err := Query[Nested](httptest.NewRequest("GET", "/?items[0].name=a&items[1].name=&owner[id]=bad", nil))
	_, d := detailsOf(t, err)
	if d["items.1.name"][0] != "The items.1.name field is required." || len(d["owner.id"]) == 0 {
		t.Errorf("details = %v", d)
	}
	// Dotted notation also works.
	_, err = Query[Nested](httptest.NewRequest("GET", "/?author.email=bad", nil))
	_, d = detailsOf(t, err)
	if len(d["author.name"]) == 0 || len(d["author.email"]) == 0 {
		t.Errorf("dotted nested details = %v", d)
	}
}

func TestRuleMatrix(t *testing.T) {
	tests := []struct {
		rule  Rule
		value any
		want  string // "" passes
	}{
		{Email, "a@b.co", ""},
		{Email, "a@b", "The Value field must be a valid email address."},
		{URL, "https://x.io/p", ""},
		{URL, "not a url", "The Value field must be a valid URL."},
		{UUID, "123E4567-E89B-12D3-A456-426614174000", ""},
		{UUID, "123e4567", "The Value field must be a valid UUID."},
		{Alpha, "abcé", ""},
		{Alpha, "abc1", "The Value field must only contain letters."},
		{AlphaNum, "ab1", ""},
		{AlphaNum, "ab-1", "The Value field must only contain letters and numbers."},
		{Numeric, "12.5", ""},
		{Numeric, "-1", "The Value field must be a number."},
		{Numeric, 3, ""},
		{Digits(3), "123", ""},
		{Digits(3), "12", "The Value field must be 3 digits."},
		{Digits(3), "1a3", "The Value field must be 3 digits."},
		{Digits(3), 123, ""},
		{Digits(3), 123.0, "The Value field must be 3 digits."},
		{InValues("a", "b"), "c", "The selected Value is invalid."},
		{NotInValues("a"), "b", ""},
		{NotInValues("a"), "a", "The selected Value is invalid."},
		{Boolean, true, ""},
		{Boolean, "x", "The Value field must be true or false."},
		{IP, "10.0.0.1", ""},
		{IP, "10.0.0.256", "The Value field must be a valid IP address."},
		{IPV4, "::1", "The Value field must be a valid IPv4 address."},
		{Date, "2024-02-29", ""},
		{Date, "2023-02-29", "The Value field must be a valid date."},
		{DateTime, "2026-12-05T10:30:00Z", ""},
		{DateTime, "2026-12-05", "The Value field must be a valid date."},
		{Contains("a"), "cat", ""},
		{Contains("a"), "dog", "The Value field must contain a."},
		{StartsWith("a"), "abc", ""},
		{StartsWith("a"), "xabc", "The Value field must start with a."},
		{EndsWith("z"), "abc", "The Value field must end with z."},
		{Between(2, 3), "ab", ""},
		{Between(2, 3), "abcd", "The Value field must be between 2 and 3 characters."},
		{Between(2, 3), 3, ""},
		{Between(2, 3), 4, "The Value field must be between 2 and 3."},
		{Size(2), "ab", ""},
		{Size(2), "abc", "The Value field must be 2 characters."},
		{Size(2), 2, ""},
		{Size(2), 3, "The Value field must be 2."},
		{Len[string](2), "ab", ""},
		{Len[string](2), 2, "The Value field must have the correct size."},
		{Max(2), 3, "The Value field must not be greater than 2."},
		{Max(2), []string{"a", "b", "c"}, "The Value field must not have more than 2 items."},
		{Min(2), 1, "The Value field must be at least 2."},
		{Min(2), []string{"a"}, "The Value field must have at least 2 items."},
		{List, []string{}, ""},
		{List, "x", "The Value field must be an array."},
		{Regexp(regexp.MustCompile(`^a`), ""), "b", "The Value field format is invalid."},
	}
	for _, tt := range tests {
		f := Field{Name: "Value", Value: tt.value}
		err := tt.rule.Validate(context.Background(), f)
		if tt.want == "" {
			if err != nil {
				t.Errorf("%T %v: got %v, want pass", tt.rule, tt.value, err)
			}
			continue
		}
		var fail *Failure
		if !errors.As(err, &fail) {
			t.Errorf("%T %v: got %v, want %q", tt.rule, tt.value, err, tt.want)
			continue
		}
		got := strings.ReplaceAll(fail.Message, ":attribute", "Value")
		for k, v := range fail.Replace {
			got = strings.ReplaceAll(got, ":"+k, v)
		}
		if got != tt.want {
			t.Errorf("%T %v: got %q, want %q", tt.rule, tt.value, got, tt.want)
		}
	}
}

type noRulesQuery struct {
	N  int       `query:"n"`
	At time.Time `query:"at"`
}

type roleType string

type phaseFEdgeForm struct {
	Role     roleType          `json:"role"`
	Primary  *Author           `json:"primary"`
	Billing  *Author           `json:"billing"`
	ItemsMap map[string]Item   `json:"items_map"`
	Matrix   [][]Item          `json:"matrix"`
	OptSub   Sometimes[Author] `json:"opt_sub"`
	Val      string            `json:"val"`
}

func (f *phaseFEdgeForm) Rules() Rules {
	return For(f,
		FieldOf(&f.Role, InValues("admin", "user"), nil),
		FieldOf(&f.Val, Func(func(_ context.Context, _ any) error { return errors.New("bad :attribute=:value") })),
	)
}

func TestPhaseFEdgeCases(t *testing.T) {
	// 1. Query without Rules() still returns parse errors & supports TextUnmarshaler.
	if _, err := Query[noRulesQuery](httptest.NewRequest("GET", "/?n=abc", nil)); err == nil {
		t.Fatal("Query without Rules should return parse error")
	}
	qok, err := Query[noRulesQuery](httptest.NewRequest("GET", "/?n=7&at=2026-12-06T10:00:00Z", nil))
	if err != nil || qok.N != 7 || qok.At.IsZero() {
		t.Fatalf("Query TextUnmarshaler = (%+v, %v)", qok, err)
	}

	// 2. Empty sub-param does not allocate *Owner pointer.
	nestedQ, err := Query[Nested](httptest.NewRequest("GET", "/?title=ok&owner.id=", nil))
	if err != nil {
		t.Fatalf("empty owner.id query failed: %v", err)
	}
	if nestedQ.Owner != nil {
		t.Fatalf("empty owner.id allocated Owner: %+v", nestedQ.Owner)
	}

	// 3. Slice quota (>1024 elements) rejected cleanly.
	big := `{"title":"t","items":[` + strings.Repeat(`{"name":"a","price":1},`, 1025) + `{"name":"a","price":1}]}`
	if _, err := BindJSON[Nested](strings.NewReader(big)); err == nil {
		t.Fatal("expected slice quota error for >1024 elements")
	}

	// 4. DAG shared pointer backtracking checks both paths; map & [][] recursion; custom string type; :value.
	shared := &Author{Email: "bad"}
	f := phaseFEdgeForm{
		Role:     roleType("guest"),
		Primary:  shared,
		Billing:  shared,
		ItemsMap: map[string]Item{"k1": {Price: 0}},
		Matrix:   [][]Item{{{Price: 0}}},
		Val:      "xyz",
	}
	err = Validate(context.Background(), &f)
	_, d := detailsOf(t, err)
	for _, wantKey := range []string{"role", "primary.name", "billing.name", "items_map.k1.name", "matrix.0.0.name", "val"} {
		if len(d[wantKey]) == 0 {
			t.Errorf("missing error key %q in %v", wantKey, d)
		}
	}
	if got := d["val"][0]; got != "bad val=xyz" {
		t.Errorf(":value replacement = %q, want %q", got, "bad val=xyz")
	}

	// 5. Sometimes[Author] with JSON null + strict Numeric/Email/URL.
	mustFail[phaseFEdgeForm](t, `{"role":"admin","opt_sub":null,"val":"x"}`, map[string][]string{
		"opt_sub.name": {"The opt_sub.name field is required."},
		"val":          {"bad val=x"},
	})
	if err := Numeric.Validate(context.Background(), Field{Name: "x", Value: math.NaN()}); err == nil {
		t.Fatal("Numeric accepted NaN")
	}
	if err := Numeric.Validate(context.Background(), Field{Name: "x", Value: math.Inf(1)}); err == nil {
		t.Fatal("Numeric accepted +Inf")
	}
	if err := Email.Validate(context.Background(), Field{Name: "e", Value: "a@b..com"}); err == nil {
		t.Fatal("Email accepted consecutive dots")
	}
	if err := URL.Validate(context.Background(), Field{Name: "u", Value: "https://example.com:99999/x"}); err == nil {
		t.Fatal("URL accepted invalid port")
	}
	_ = strconv.Itoa(0)
}

func BenchmarkBindValidate(b *testing.B) {
	payload := `{"name":"Ann","email":"ann@example.com","password":"secret12","password_confirmation":"secret12","age":30,"terms":true,"avatar":"https://x.io/a.png","ref":"123e4567-e89b-12d3-a456-426614174000","homepage":"https://x.io","code":"0042","kind":"a","since":"2026-02-28","unknown1":{"nested":[1,2,3]},"unknown2":"skip"}`
	b.ReportAllocs()
	for b.Loop() {
		if _, err := BindJSON[Account](strings.NewReader(payload)); err != nil {
			b.Fatal(err)
		}
	}
}
