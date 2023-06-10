package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseAppliesDefaults(t *testing.T) {
	cfg, err := Parse([]byte(`{"listeners":[{"listen":":4500","primaries":["10.0.0.1:3670"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	l := cfg.Listeners[0]
	if l.Name != ":4500" {
		t.Errorf("Name = %q, want the listen address", l.Name)
	}
	if time.Duration(l.DialTimeout) != DefaultDialTimeout {
		t.Errorf("DialTimeout = %s", time.Duration(l.DialTimeout))
	}
	if time.Duration(l.ShadowWriteTimeout) != DefaultShadowWriteTimeout {
		t.Errorf("ShadowWriteTimeout = %s", time.Duration(l.ShadowWriteTimeout))
	}
	if l.ShadowBufferBytes != DefaultShadowBufferBytes {
		t.Errorf("ShadowBufferBytes = %d", l.ShadowBufferBytes)
	}
	if l.IdleTimeout != 0 {
		t.Errorf("IdleTimeout = %s, want disabled", time.Duration(l.IdleTimeout))
	}
}

func TestExampleConfigIsValid(t *testing.T) {
	cfg, err := Load("../../examples/config.json")
	if err != nil {
		t.Fatal(err)
	}
	l := cfg.Listeners[0]
	if l.Name != "demo" || len(l.Shadows) != 1 || time.Duration(l.IdleTimeout) != 10*time.Minute {
		t.Fatalf("unexpected example config: %+v", l)
	}
}

func TestParseRejectsInvalidConfigs(t *testing.T) {
	listener := func(fields string) string {
		return `{"listeners":[{"listen":":4500","primaries":["10.0.0.1:3670"]` + fields + `}]}`
	}
	cases := []struct {
		name, json, wantErr string
	}{
		{"no listeners", `{"listeners":[]}`, "at least one listener"},
		{"no primaries", `{"listeners":[{"listen":":4500"}]}`, "at least one primary"},
		{"primary without port", `{"listeners":[{"listen":":4500","primaries":["10.0.0.1"]}]}`, "missing port"},
		{"primary without host", `{"listeners":[{"listen":":4500","primaries":[":3670"]}]}`, "missing host"},
		{"port out of range", listener(`,"shadows":["10.0.0.2:70000"]`), "invalid port"},
		{"unknown field", listener(`,"shadow":["10.0.0.2:3671"]`), `unknown field "shadow"`},
		{"duration typo", listener(`,"dial_timeout":"3 seconds"`), "unknown unit"},
		{"duration as number", listener(`,"dial_timeout":3`), "must be a string"},
		{"negative duration", listener(`,"idle_timeout":"-1s"`), "must not be negative"},
		{"negative buffer", listener(`,"shadow_buffer_bytes":-1`), "must not be negative"},
		{"bad metrics address", `{"metrics_addr":"9100","listeners":[{"listen":":4500","primaries":["a:1"]}]}`, "metrics_addr"},
		{
			"duplicate listen",
			`{"listeners":[{"name":"a","listen":":4500","primaries":["a:1"]},{"name":"b","listen":":4500","primaries":["a:1"]}]}`,
			"duplicate listen address",
		},
		{
			"duplicate name",
			`{"listeners":[{"name":"a","listen":":4500","primaries":["a:1"]},{"name":"a","listen":":4501","primaries":["a:1"]}]}`,
			`duplicate name "a"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.json))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestValidateReportsEveryProblem(t *testing.T) {
	_, err := Parse([]byte(`{"listeners":[{"listen":"nope","primaries":[]}]}`))
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"listen:", "at least one primary"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

func TestDurationRoundTrip(t *testing.T) {
	d := Duration(1500 * time.Millisecond)
	b, err := d.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var back Duration
	if err := back.UnmarshalJSON(b); err != nil || back != d {
		t.Fatalf("round trip of %s gave %s (%v)", b, time.Duration(back), err)
	}
}
