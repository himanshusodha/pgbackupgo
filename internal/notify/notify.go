// Package notify posts alerts to a webhook. The body has a "text" field, so a
// Slack incoming webhook can be used as it is.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/himanshusodha/pgbackupgo/internal/config"
)

// Event is one alert.
type Event struct {
	Text     string    `json:"text"`
	Event    string    `json:"event"` // backup_failed, retention_failed, wal_lag, ...
	Database string    `json:"database"`
	Time     time.Time `json:"time"`
}

// maxText keeps a long server log out of a chat channel.
const maxText = 600

var urlPasswordRe = regexp.MustCompile(`(://[^/\s:@]*:)[^\s/]+@`)

// Redactor removes secrets from text that leaves the machine.
type Redactor struct{ secrets []string }

// NewRedactor collects the secrets named in the config.
func NewRedactor(cfg *config.Config) Redactor {
	var r Redactor
	add := func(values ...string) {
		for _, v := range values {
			if len(v) >= 4 { // shorter ones would blank out ordinary text
				r.secrets = append(r.secrets, v)
			}
		}
	}
	add(cfg.Repo.EncryptionKey, cfg.Repo.S3.AccessKey, cfg.Repo.S3.SecretKey, cfg.API.Token, cfg.Alerts.WebhookURL)
	for _, db := range cfg.Databases {
		// Handles both the URL and the "key=value" forms.
		if c, err := pgconn.ParseConfig(db.URL); err == nil {
			add(c.Password, url.QueryEscape(c.Password))
		}
	}
	return r
}

// Clean returns the first line of text, without secrets and cut to a sensible
// length. Later lines are program output that has no place in a chat channel.
func (r Redactor) Clean(text string) string {
	text, _, _ = strings.Cut(text, "\n")
	for _, s := range r.secrets {
		text = strings.ReplaceAll(text, s, "***")
	}
	text = urlPasswordRe.ReplaceAllString(text, "${1}***@")
	if len(text) > maxText {
		text = strings.ToValidUTF8(text[:maxText], "") + "…"
	}
	return text
}

// Send posts e to webhook. Errors never contain the webhook URL.
func Send(ctx context.Context, webhook string, e Event) error {
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhook, bytes.NewReader(body))
	if err != nil {
		return errors.New("webhook: invalid URL")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return fmt.Errorf("webhook: %w", err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("webhook: answered %s", resp.Status)
	}
	return nil
}
