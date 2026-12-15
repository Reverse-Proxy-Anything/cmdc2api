package errs

import "testing"

func TestStatusFromMessage(t *testing.T) {
	cases := []struct {
		name string
		msg  string
		want int
	}{
		{"angle-bracket prefix", "<429> slow down", 429},
		{"angle-bracket 500", "<500> internal error", 500},
		{"embedded JSON 1.96.2", `429 {"error":{"type":"rate_limit_error","message":"too many requests"}}`, 429},
		{"embedded JSON 400", `400 {"error":{"type":"invalid_request_error","message":"bad input"}}`, 400},
		{"embedded JSON missing error.message ignored", `429 {"error":{}}`, 502},
		{"embedded JSON non-3-digit prefix ignored", `rate 429 {"error":{"message":"slow"}}`, 502},
		{"plain message fallback", "upstream exploded", 502},
		{"empty fallback", "", 502},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := StatusFromMessage(tc.msg); got != tc.want {
				t.Errorf("StatusFromMessage(%q) = %d, want %d", tc.msg, got, tc.want)
			}
		})
	}
}

func TestMapEventWithStatus(t *testing.T) {
	t.Run("structured statusCode preserved when message has no prefix", func(t *testing.T) {
		status, typ, msg, retry := MapEventWithStatus("rate limited", 429)
		if status != 429 || typ != "rate_limit_error" || msg != "rate limited" || retry != 30 {
			t.Fatalf("got (%d, %q, %q, %d), want (429, rate_limit_error, rate limited, 30)", status, typ, msg, retry)
		}
	})

	t.Run("structured statusCode 402 maps to 429 with retry", func(t *testing.T) {
		status, typ, _, retry := MapEventWithStatus("payment required", 402)
		if status != 429 || typ != "rate_limit_error" || retry != 30 {
			t.Fatalf("got (%d, %q, retry=%d), want (429, rate_limit_error, retry=30)", status, typ, retry)
		}
	})

	t.Run("structured statusCode 503 maps to overloaded", func(t *testing.T) {
		status, typ, _, retry := MapEventWithStatus("overloaded", 503)
		if status != 503 || typ != "overloaded_error" || retry != 0 {
			t.Fatalf("got (%d, %q, retry=%d), want (503, overloaded_error, retry=0)", status, typ, retry)
		}
	})

	t.Run("embedded status takes precedence over statusCode", func(t *testing.T) {
		status, typ, _, retry := MapEventWithStatus(`429 {"error":{"type":"rate_limit_error","message":"slow"}}`, 500)
		if status != 429 || typ != "rate_limit_error" || retry != 30 {
			t.Fatalf("got (%d, %q, retry=%d), want (429, rate_limit_error, retry=30)", status, typ, retry)
		}
	})

	t.Run("empty message falls back to Stream error and 502", func(t *testing.T) {
		status, typ, msg, retry := MapEventWithStatus("", 0)
		if status != 502 || typ != "api_error" || msg != "Stream error" || retry != 0 {
			t.Fatalf("got (%d, %q, %q, %d), want (502, api_error, Stream error, 0)", status, typ, msg, retry)
		}
	})

	t.Run("MapEvent delegates cleanly", func(t *testing.T) {
		status, typ, msg, retry := MapEvent("<401> bad token")
		if status != 401 || typ != "authentication_error" || msg != "<401> bad token" || retry != 0 {
			t.Fatalf("got (%d, %q, %q, %d)", status, typ, msg, retry)
		}
	})
}
