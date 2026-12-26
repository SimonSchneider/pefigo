package model_test

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/SimonSchneider/pefigo/internal/model"
	"github.com/SimonSchneider/pefigo/pkg/uncertain"
)

// exportJSON is svc's export as a reader of the exported file sees it.
func exportJSON(t *testing.T, svc *model.Service) (exported struct {
	SchemaVersion string                      `json:"schema_version"`
	ExportedAt    string                      `json:"exported_at"`
	Tables        map[string][]map[string]any `json:"tables"`
}) {
	t.Helper()
	export, err := svc.ExportData(t.Context())
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	b, err := json.Marshal(export)
	if err != nil {
		t.Fatalf("marshal export: %v", err)
	}
	if err := json.Unmarshal(b, &exported); err != nil {
		t.Fatalf("unmarshal export: %v", err)
	}
	return exported
}

func TestExportHoldsARowOfEveryForecastInput(t *testing.T) {
	svc := newTestService(t)
	seedForecastInputs(t, svc)

	exported := exportJSON(t, svc)

	want := []string{
		"account", "account_snapshot", "account_type", "app_setting", "bill", "bill_account", "bill_amount", "bill_end",
		"event", "full_parental_leave", "growth_model", "investment_round", "partial_parental_leave", "salary",
		"salary_adjustment", "salary_amount", "salary_end", "share_change", "special_date", "startup_share_account",
		"startup_share_option", "swe_yearly_params", "transfer_template", "transfer_template_category", "transfer_template_end",
	}
	var got []string
	for table, rows := range exported.Tables {
		got = append(got, table)
		if len(rows) == 0 {
			t.Errorf("expected the export to hold the seeded row of %s", table)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("expected the tables\n%v\ngot\n%v", want, got)
	}
	if exported.SchemaVersion < "0034" {
		t.Errorf("expected the latest migration as the schema version, got %q", exported.SchemaVersion)
	}
	if exported.ExportedAt == "" {
		t.Error("expected the export to say when it was made")
	}
}

func TestExportKeepsStoredValues(t *testing.T) {
	svc := newTestService(t)
	ctx := t.Context()
	acc, err := svc.UpsertAccount(ctx, model.AccountInput{Name: "Sparkonto <R&D> å"})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	day := mustParseDate("2026-01-01")
	if _, err := svc.UpsertAccountSnapshot(ctx, acc.ID, model.AccountSnapshotInput{Date: day, Balance: uncertain.NewUniform(1000.25, 2000)}); err != nil {
		t.Fatalf("create snapshot: %v", err)
	}

	tables := exportJSON(t, svc).Tables

	accounts := tables["account"]
	if len(accounts) != 1 || accounts[0]["id"] != acc.ID || accounts[0]["name"] != "Sparkonto <R&D> å" {
		t.Fatalf("expected the account, got %v", accounts)
	}
	if typeID, ok := accounts[0]["type_id"]; !ok || typeID != nil {
		t.Errorf("expected a missing account type as null, got %v (present: %t)", typeID, ok)
	}
	snapshots := tables["account_snapshot"]
	if len(snapshots) != 1 || snapshots[0]["account_id"] != acc.ID || snapshots[0]["balance"] != "uniform(1000.25,2000)" || snapshots[0]["date"] != float64(day) {
		t.Errorf("expected the Snapshot with its uncertain balance, got %v", snapshots)
	}
}

func TestExportHoldsEmptyTablesAsEmptyLists(t *testing.T) {
	accounts, ok := exportJSON(t, newTestService(t)).Tables["account"]
	if !ok || accounts == nil || len(accounts) != 0 {
		t.Errorf("expected no accounts as an empty list, got %v (present: %t)", accounts, ok)
	}
}
