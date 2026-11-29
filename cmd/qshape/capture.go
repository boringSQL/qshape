package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"

	"github.com/boringsql/qshape"
	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"
)

func captureCmd() *cobra.Command {
	var (
		minCalls   int64
		limit      int
		database   string
		policyPath string
	)
	cmd := &cobra.Command{
		Use:   "capture <conn-string>",
		Short: "Fetch pg_stat_statements (with timing) from a live PG and cluster it",
		Long: `Connect to a PostgreSQL node, read pg_stat_statements directly,
and emit JSON clusters on stdout.

Requires the pg_stat_statements extension to be loaded and created
in the target database. Requires PostgreSQL 13+ for the *_exec_time
columns; older releases use the legacy total_time naming and are not
supported.

Connection string accepts libpq URLs (postgres://user:pass@host/db)
or keyword/value form (host=... user=... dbname=...).`,
		Args: cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return runCapture(args[0], minCalls, limit, database, policyPath)
		},
	}
	cmd.Flags().Int64Var(&minCalls, "min-calls", 0, "exclude queries with calls <= this value")
	cmd.Flags().IntVar(&limit, "limit", 0, "limit to top N by total_exec_time (0 = no limit)")
	cmd.Flags().StringVar(&database, "database", "", "filter to a specific database name (default: all)")
	cmd.Flags().StringVar(&policyPath, "policy-file", "", "JSON policy override for tag classification")
	return cmd
}

func runCapture(connStr string, minCalls int64, limit int, database, policyPath string) error {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, connStr)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close(ctx)

	query, args := buildCaptureQuery(database, minCalls, limit)
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("query pg_stat_statements (extension installed? PG 13+?): %w", err)
	}
	defer rows.Close()

	var queries []qshape.Query
	for rows.Next() {
		q, err := scanCaptureRow(rows.Scan)
		if err != nil {
			return fmt.Errorf("scan: %w", err)
		}
		queries = append(queries, q)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	policy, err := loadPolicy(policyPath)
	if err != nil {
		return err
	}
	clusters, err := qshape.GroupWithPolicy(queries, policy)
	if err != nil {
		return err
	}

	fmt.Fprintf(os.Stderr, "captured %d queries → %d clusters\n", len(queries), len(clusters))

	appNames := fetchApplicationNames(ctx, conn)

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(clustersDoc{
		SchemaVersion:            currentSchemaVersion,
		ObservedApplicationNames: appNames,
		Clusters:                 clusters,
	})
}

// captureSelect's column order is scanCaptureRow's contract. Dirtied/written blocks are
// write traffic, not the work a plan did, and stay out.
const captureSelect = `SELECT s.queryid, s.calls, s.query,
       s.total_exec_time, s.mean_exec_time, s.stddev_exec_time, s.rows,
       s.shared_blks_hit, s.shared_blks_read
FROM pg_stat_statements s`

func buildCaptureQuery(database string, minCalls int64, limit int) (string, []any) {
	var sb strings.Builder
	sb.WriteString(captureSelect)
	args := []any{}
	where := []string{}
	if database != "" {
		sb.WriteString("\nJOIN pg_database d ON d.oid = s.dbid")
		where = append(where, fmt.Sprintf("d.datname = $%d", len(args)+1))
		args = append(args, database)
	}
	where = append(where, fmt.Sprintf("s.calls > $%d", len(args)+1))
	args = append(args, minCalls)
	// Skip session/meta statements: they can't be PREPAREd (DISCARD,
	// BEGIN/COMMIT, SET, SHOW, VACUUM, ANALYZE, reload) and qshape's own
	// EXPLAIN / PREPARE / DEALLOCATE probes pollute pg_stat_statements.
	where = append(where, `s.query !~* '^\s*(discard|begin|start|commit|rollback|savepoint|release|set|reset|show|listen|unlisten|notify|checkpoint|vacuum|analyze|reindex|cluster|explain|prepare|deallocate|execute|close|fetch|move|lock)\M'`)
	sb.WriteString("\nWHERE ")
	sb.WriteString(strings.Join(where, " AND "))
	sb.WriteString("\nORDER BY s.total_exec_time DESC")
	if limit > 0 {
		sb.WriteString(fmt.Sprintf("\nLIMIT %d", limit))
	}
	return sb.String(), args
}

// scanCaptureRow reads one row in capture's SELECT column order; the block counters stay
// pointers so "not measured" never reads as zero blocks.
func scanCaptureRow(scan func(dest ...any) error) (qshape.Query, error) {
	var (
		qid, calls, rowCount            int64
		raw                             string
		totalExec, meanExec, stddevExec float64
		blksHit, blksRead               int64
	)
	if err := scan(&qid, &calls, &raw, &totalExec, &meanExec, &stddevExec, &rowCount, &blksHit, &blksRead); err != nil {
		return qshape.Query{}, err
	}
	return qshape.Query{
		QueryID:          qid,
		Calls:            calls,
		Raw:              raw,
		TotalExecTimeMs:  totalExec,
		MeanExecTimeMs:   meanExec,
		StddevExecTimeMs: stddevExec,
		Rows:             rowCount,
		SharedBlksHit:    &blksHit,
		SharedBlksRead:   &blksRead,
	}, nil
}

func fetchApplicationNames(ctx context.Context, conn *pgx.Conn) []string {
	rows, err := conn.Query(ctx, `SELECT DISTINCT application_name FROM pg_stat_activity
WHERE application_name <> '' AND pid <> pg_backend_pid()`)
	if err != nil {
		slog.Warn("could not read pg_stat_activity application_name", "err", err)
		return nil
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			slog.Warn("scan application_name", "err", err)
			return nil
		}
		names = append(names, n)
	}
	if err := rows.Err(); err != nil {
		slog.Warn("iterate application_name", "err", err)
		return nil
	}
	sort.Strings(names)
	return names
}
