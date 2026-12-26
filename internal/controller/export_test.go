package controller_test

import (
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/SimonSchneider/pefigo/internal/model"
)

func TestExportTabLinksToTheExport(t *testing.T) {
	_, srv := newSettingsServer(t)

	resp, err := srv.Client().Get(srv.URL + "/settings?tab=export")
	if err != nil {
		t.Fatalf("get settings: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read settings: %v", err)
	}
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `href="/settings/export"`) {
		t.Fatalf("expected a link to the export, got %d: %s", resp.StatusCode, body)
	}
}

func TestExportDownloadsAJSONFile(t *testing.T) {
	svc, srv := newSettingsServer(t)
	acc, err := svc.UpsertAccount(t.Context(), model.AccountInput{Name: "Savings"})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}

	resp, err := srv.Client().Get(srv.URL + "/settings/export")
	if err != nil {
		t.Fatalf("get export: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("expected JSON, got %d with content type %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("expected the export not to be cached, got Cache-Control %q", got)
	}
	disposition, params, err := mime.ParseMediaType(resp.Header.Get("Content-Disposition"))
	if err != nil || disposition != "attachment" || !regexp.MustCompile(`^pefi-\d{4}-\d{2}-\d{2}\.json$`).MatchString(params["filename"]) {
		t.Errorf("expected a dated JSON attachment, got %q (%v)", resp.Header.Get("Content-Disposition"), err)
	}
	var exported struct {
		Tables map[string][]map[string]any `json:"tables"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&exported); err != nil {
		t.Fatalf("decode export: %v", err)
	}
	if accounts := exported.Tables["account"]; len(accounts) != 1 || accounts[0]["id"] != acc.ID {
		t.Errorf("expected the account in the export, got %v", accounts)
	}
}
