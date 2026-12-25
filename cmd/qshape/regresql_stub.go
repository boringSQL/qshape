package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/boringsql/qshape"
	pg_query "github.com/boringsql/qshape/internal/pgparse"
	"github.com/boringsql/qshape/tags"
	"github.com/spf13/cobra"
)

var paramRE = regexp.MustCompile(`\$(\d+)`)

func regresqlStubCmd() *cobra.Command {
	var (
		inPath   string
		outDir   string
		top      int
		minCalls int64
	)
	cmd := &cobra.Command{
		Use:   "regresql-stub",
		Short: "Generate regresql sql/ skeletons from clusters.json",
		Long: `Walk a clusters.json and emit regresql sql/ skeletons for the top N
clusters.

Each cluster becomes a .sql file (canonical SQL with $N → :paramN).
Plan YAML generation is temporarily disabled.`,
		Args: cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return runRegresqlStub(inPath, outDir, top, minCalls)
		},
	}
	cmd.Flags().StringVar(&inPath, "in", "", "input clusters.json (default: stdin)")
	cmd.Flags().StringVar(&outDir, "out", "regresql-stubs", "output directory")
	cmd.Flags().IntVar(&top, "top", 10, "number of top clusters to emit")
	cmd.Flags().Int64Var(&minCalls, "min-calls", 0, "skip clusters with total_calls <= this")
	return cmd
}

func runRegresqlStub(inPath, outDir string, top int, minCalls int64) error {
	// TODO: plans/ generation is temporarily disabled — only sql/ stubs are created
	doc, err := loadClustersDoc(inPath)
	if err != nil {
		return err
	}

	sqlDir := filepath.Join(outDir, "sql")
	if err := os.MkdirAll(sqlDir, 0o755); err != nil {
		return err
	}

	emitted := 0
	for _, c := range doc.Clusters {
		if emitted >= top {
			break
		}
		if c.Fingerprint == "" {
			continue
		}
		if c.TotalCalls <= minCalls {
			continue
		}

		emitted++
		slug := stubSlugFor(emitted, c)
		sql := rewriteParams(c.Canonical)

		sqlPath := filepath.Join(sqlDir, slug+".sql")
		if err := writeSQLStub(sqlPath, slug, c, sql); err != nil {
			return err
		}
	}

	fmt.Fprintf(os.Stderr, "wrote %d stubs to %s\n", emitted, outDir)
	return nil
}

func stubSlug(rank int, fp string) string {
	prefix := strings.TrimPrefix(fp, "sha1:")
	if len(prefix) > 8 {
		prefix = prefix[:8]
	}
	return fmt.Sprintf("q%02d-%s", rank, prefix)
}

func stubSlugFor(rank int, c qshape.Cluster) string {
	if name := tags.SanitizeName(c.RegresqlMeta["name"]); name != "" {
		return name
	}
	if name := tags.SanitizeName(syntheticName(c.Owners)); name != "" {
		return name
	}
	return stubSlug(rank, c.Fingerprint)
}

func syntheticName(owners map[string]string) string {
	parts := make([]string, 0, 3)
	for _, k := range []string{"application", "controller", "action"} {
		if v := owners[k]; v != "" {
			parts = append(parts, v)
		}
	}
	if v := owners["job"]; v != "" && len(parts) == 0 {
		parts = append(parts, v)
	}
	return strings.Join(parts, "-")
}

// rewriteParams replaces $N with :paramN. $1 → :param1, $2 → :param2, ...
// Only PARAM tokens are rewritten, not $N text inside string literals.
func rewriteParams(sql string) string {
	res, err := pg_query.Scan(sql)
	if err != nil {
		return paramRE.ReplaceAllStringFunc(sql, func(m string) string {
			return ":param" + m[1:]
		})
	}
	var b strings.Builder
	var last int32
	for _, tok := range res.Tokens {
		if tok.Token != pg_query.Token_PARAM {
			continue
		}
		b.WriteString(sql[last:tok.Start])
		b.WriteString(":param" + sql[tok.Start+1:tok.End])
		last = tok.End
	}
	b.WriteString(sql[last:])
	return b.String()
}

func writeSQLStub(path, slug string, c qshape.Cluster, sql string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "-- name: %s\n", slug)
	if d := c.RegresqlMeta["description"]; d != "" {
		fmt.Fprintf(&b, "-- description: %s\n", d)
	}
	for _, k := range []string{"max-cost", "required-nodes", "timeout"} {
		if v := c.RegresqlMeta[k]; v != "" {
			fmt.Fprintf(&b, "-- %s: %s\n", k, v)
		}
	}
	ownerKeys := make([]string, 0, len(c.Owners))
	for k := range c.Owners {
		ownerKeys = append(ownerKeys, k)
	}
	sort.Strings(ownerKeys)
	for _, k := range ownerKeys {
		fmt.Fprintf(&b, "-- tag-%s: %s\n", k, c.Owners[k])
	}
	fmt.Fprintf(&b, "-- Generated from qshape cluster %s\n", c.Fingerprint)
	fmt.Fprintf(&b, "-- Total calls (prod): %d across %d member variants\n", c.TotalCalls, len(c.Members))
	fmt.Fprintf(&b, "-- TODO: rename this slug, review canonical SQL, replace :paramN with meaningful names\n")
	b.WriteString(sql)
	if !strings.HasSuffix(sql, "\n") {
		b.WriteString("\n")
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

func loadClustersDoc(path string) (*clustersDoc, error) {
	var r io.Reader = os.Stdin
	if path != "" {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		r = f
	}
	var doc clustersDoc
	if err := json.NewDecoder(r).Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode clusters.json: %w", err)
	}
	if err := validateSchemaVersion(&doc); err != nil {
		return nil, err
	}
	return &doc, nil
}
