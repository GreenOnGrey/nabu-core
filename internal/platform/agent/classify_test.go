package agent

import "testing"

// ERR-01…06, ERR-10 (unit part): Pi's errorMessage formats classified by status and text.
func TestClassify(t *testing.T) {
	cases := []struct {
		in     string
		class  ErrorClass
		status int
		msg    string
	}{
		{`402: {"message":"Insufficient Balance","type":"api_error","code":"402"}`, ErrInsufficientBalance, 402, "Insufficient Balance"},
		{`401: {"message":"Authentication Fails, Your api key: ****abcd is invalid"}`, ErrAuth, 401, "Authentication Fails, Your api key: ****abcd is invalid"},
		{`403: forbidden`, ErrAuth, 403, "forbidden"},
		{`429: {"message":"Rate limit reached"}`, ErrRateLimit, 429, "Rate limit reached"},
		{`503: {"message":"Service Unavailable"}`, ErrUnavailable, 503, "Service Unavailable"},
		{`500: oops`, ErrUnavailable, 500, "oops"},
		{`400: {"message":"This model's maximum context length is 131072 tokens. However, you requested 200000 tokens"}`, ErrContextOverflow, 400, ""},
		{`400: {"error":{"message":"Invalid request"}}`, ErrBadRequest, 400, "Invalid request"},
		{`422: unprocessable`, ErrBadRequest, 422, "unprocessable"},
		{`Request timed out after 300000 ms`, ErrUnavailable, 0, ""},
		// A connect timeout names the address with its port: the port is not a status (ERR-01…06).
		{`Request timed out.: Connect Timeout Error (attempted address: model.example:443, timeout: 10000ms) (UND_ERR_CONNECT_TIMEOUT)`, ErrUnavailable, 0, ""},
		{`connect ECONNREFUSED 10.0.0.1:8080`, ErrUnavailable, 0, ""},
		{`Error 500: upstream is down`, ErrUnavailable, 500, ""},
		{`fetch failed`, ErrUnavailable, 0, ""},
		{`Your account has insufficient balance`, ErrInsufficientBalance, 0, ""},
		{`something odd`, ErrBadRequest, 0, "something odd"},
	}
	for _, c := range cases {
		got := Classify(c.in)
		if got.Class != c.class || got.HTTPStatus != c.status {
			t.Errorf("%q → %s %d, want %s %d", c.in, got.Class, got.HTTPStatus, c.class, c.status)
		}
		if c.msg != "" && got.Message != c.msg {
			t.Errorf("%q message %q, want %q", c.in, got.Message, c.msg)
		}
	}
}

func TestClassBehaviour(t *testing.T) {
	if ErrInsufficientBalance.Retryable() || ErrAuth.Retryable() || ErrBadRequest.Retryable() {
		t.Fatal("connection and request errors are not retryable by the user")
	}
	if !ErrRateLimit.Retryable() || !ErrUnavailable.Retryable() {
		t.Fatal("transient errors are retryable")
	}
	if !ErrOutputLimit.Retryable() || !ErrEmptyAnswer.Retryable() {
		t.Fatal("empty answers and output limits must be retryable")
	}
	if !ErrInsufficientBalance.ConnectionProblem() || !ErrAuth.ConnectionProblem() || ErrRateLimit.ConnectionProblem() {
		t.Fatal("connection problems")
	}
}

func TestThinkingLevels(t *testing.T) {
	high, max := "high", "max"
	m := ModelDef{ID: "deepseek-v4-pro", Reasoning: true, ThinkingLevelMap: map[string]*string{"minimal": nil, "low": nil, "medium": nil, "high": &high, "xhigh": &max}}
	got := m.ThinkingLevels()
	if len(got) != 3 || got[0] != "off" || got[1] != "high" || got[2] != "xhigh" {
		t.Fatalf("levels %v", got)
	}
	if m.SupportsThinking("medium") || !m.SupportsThinking("xhigh") {
		t.Fatal("support")
	}
	if l := (ModelDef{ID: "x"}).ThinkingLevels(); len(l) != 1 || l[0] != "off" {
		t.Fatalf("no reasoning %v", l)
	}
}

// LIT-14, LIT-15, LIT-16 (FTR.NAB.CMN-0012 R5): LiteLLM budget_exceeded is a
// separate non-retryable class on both 422 and 429; other 422 and 429 answers
// keep their classes.
func TestClassifyBudgetExceeded(t *testing.T) {
	cases := []struct {
		in    string
		class ErrorClass
	}{
		{`422: {"error":{"message":"Budget has been exceeded! Key=litellm (sk-...1234) Current cost: 0.06, Max budget: 0.05","type":"budget_exceeded","param":null,"code":"422"}}`, ErrBudgetExceeded},
		{`429: {"error":{"message":"Budget has been exceeded!","type":"budget_exceeded"}}`, ErrBudgetExceeded},
		{`422: {"error":{"message":"invalid field"}}`, ErrBadRequest},
		{`429: {"error":{"message":"Rate limit reached"}}`, ErrRateLimit},
	}
	for _, c := range cases {
		got := Classify(c.in)
		if got.Class != c.class {
			t.Errorf("%q → %s, want %s", c.in, got.Class, c.class)
		}
	}
	if ErrBudgetExceeded.Retryable() || ErrBudgetExceeded.ConnectionProblem() {
		t.Fatal("budget_exceeded must not be retryable or mark the connection broken")
	}
}
