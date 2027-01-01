package notify

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/himanshusodha/pgbackupgo/internal/config"
)

func TestCleanRemovesSecrets(t *testing.T) {
	pw := "hunter2" + "secret"
	cfg, err := config.Parse([]byte("[repo]\npath = \"/r\"\n[api]\ntoken = \"tok-" + "12345\"\n" +
		"[[database]]\nname = \"a\"\nurl = \"host=h user=u password=" + pw + "\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	r := NewRedactor(cfg)
	got := r.Clean("failed: " + pw + " tok-12345 at postgres://u:" + "other@h/db\nserver log line")
	for _, secret := range []string{pw, "tok-12345", "other@", "server log"} {
		if strings.Contains(got, secret) {
			t.Errorf("%q still contains %q", got, secret)
		}
	}
	if n := len(r.Clean(strings.Repeat("é", 1000))); n > maxText+8 {
		t.Errorf("not cut: %d bytes", n)
	}
}

func TestSend(t *testing.T) {
	var body, path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		body, path = string(data), r.URL.Path
		if r.URL.Path == "/T000-broken" {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	if err := Send(context.Background(), srv.URL+"/hook", Event{Text: "hello", Event: "backup_failed"}); err != nil {
		t.Fatal(err)
	}
	if path != "/hook" || !strings.Contains(body, `"text":"hello"`) {
		t.Fatalf("got %s %s", path, body)
	}
	// The URL is a secret: it must not appear in errors.
	for _, url := range []string{srv.URL + "/T000-broken", "http://127.0.0.1:1/services/T000/XXXX", "http://%zz/T000"} {
		err := Send(context.Background(), url, Event{})
		if err == nil || strings.Contains(err.Error(), "T000") {
			t.Errorf("%s: err = %v", url, err)
		}
	}
}
