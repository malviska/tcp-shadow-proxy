package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWritePrometheus(t *testing.T) {
	reg := NewRegistry()
	l := reg.NewListener(`gt"06`, []string{"10.0.0.1:5000"})
	l.ConnectionsTotal.Add(3)
	l.ConnectionsActive.Add(2)
	l.BytesUpstream.Add(100)
	l.Shadows[0].BytesDropped.Add(42)

	var out strings.Builder
	if err := reg.WritePrometheus(&out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"# TYPE shadowproxy_connections_total counter\n",
		`shadowproxy_connections_total{listener="gt\"06"} 3` + "\n",
		"# TYPE shadowproxy_connections_active gauge\n",
		`shadowproxy_connections_active{listener="gt\"06"} 2` + "\n",
		`shadowproxy_upstream_bytes_total{listener="gt\"06"} 100` + "\n",
		`shadowproxy_shadow_dropped_bytes_total{listener="gt\"06",shadow="10.0.0.1:5000"} 42` + "\n",
		"# TYPE shadowproxy_goroutines gauge\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in:\n%s", want, out.String())
		}
	}
}

func TestHandlerSetsPrometheusContentType(t *testing.T) {
	rec := httptest.NewRecorder()
	NewRegistry().Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("Content-Type = %q", ct)
	}
}
