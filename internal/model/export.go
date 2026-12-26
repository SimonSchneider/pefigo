package model

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// Export is a copy of the stored data: every Forecast Input, as it is stored. Caches, and the Dashboard
// Forecast computed from the data, are left out.
type Export struct {
	// SchemaVersion is the latest migration of the database, which says what the tables' columns mean.
	SchemaVersion string    `json:"schema_version"`
	ExportedAt    time.Time `json:"exported_at"`
	// Tables holds the rows of each table by its name, and each row's values by their column's.
	Tables map[string][]map[string]any `json:"tables"`
}

// ExportData returns the stored data. It reads every table in one transaction, so a write made
// meanwhile is in all of the export or in none of it.
func (s *Service) ExportData(ctx context.Context) (Export, error) {
	export := Export{ExportedAt: time.Now().UTC().Truncate(time.Second), Tables: make(map[string][]map[string]any)}
	err := s.inTx(ctx, func(s *Service) error {
		if err := s.tx.QueryRowContext(ctx, "SELECT max(version) FROM schema_migrations").Scan(&export.SchemaVersion); err != nil {
			return fmt.Errorf("getting the schema version: %w", err)
		}
		tables, err := forecastInputTables(ctx, s.tx)
		if err != nil {
			return fmt.Errorf("listing tables: %w", err)
		}
		for _, table := range tables {
			if export.Tables[table], err = tableRows(ctx, s.tx, table); err != nil {
				return fmt.Errorf("reading %s: %w", table, err)
			}
		}
		return nil
	})
	if err != nil {
		return Export{}, fmt.Errorf("exporting data: %w", err)
	}
	return export, nil
}

// forecastInputTables lists the tables that hold Forecast Inputs, including ones added later.
func forecastInputTables(ctx context.Context, tx *sql.Tx) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite\_%' ESCAPE '\' ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			return nil, err
		}
		if table != "schema_migrations" && !notForecastInputs[table] {
			tables = append(tables, table)
		}
	}
	return tables, rows.Err()
}

// tableRows returns every row of table, oldest first, each as its values by column.
func tableRows(ctx context.Context, tx *sql.Tx, table string) ([]map[string]any, error) {
	rows, err := tx.QueryContext(ctx, `SELECT * FROM "`+strings.ReplaceAll(table, `"`, `""`)+`" ORDER BY rowid`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	all := []map[string]any{}
	for rows.Next() {
		values := make([]any, len(columns))
		dest := make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(columns))
		for i, column := range columns {
			row[column] = values[i]
		}
		all = append(all, row)
	}
	return all, rows.Err()
}
