package checker

import (
	"fmt"
	"io"
	"slices"
	"strings"
)

// WriteText renders the report for a terminal: a verdict table, then up to
// shown violations per failing invariant with their minimal traces.
func (r Report) WriteText(w io.Writer, shown int) {
	fmt.Fprintf(w, "ops: %d total, %d ok, %d fail, %d unknown\n\n",
		r.Ops.Total, r.Ops.OK, r.Ops.Fail, r.Ops.Unknown)
	fmt.Fprintf(w, "%-20s %-6s %10s  %s\n", "invariant", "status", "violations", "note")
	for _, res := range r.Results {
		fmt.Fprintf(w, "%-20s %-6s %10d  %s\n", res.Invariant, res.Status, len(res.Violations), res.Note)
	}
	if len(r.EventLog) > 0 {
		fmt.Fprintf(w, "\n%-22s %-6s %10s  %s\n", "event log", "status", "violations", "note")
		for _, res := range r.EventLog {
			fmt.Fprintf(w, "%-22s %-6s %10d  %s\n", res.Invariant, res.Status, len(res.Violations), res.Note)
		}
	}
	if len(r.Liveness) > 0 {
		fmt.Fprintf(w, "\n%-22s %-6s %10s  %s\n", "liveness", "status", "violations", "note")
		for _, res := range r.Liveness {
			fmt.Fprintf(w, "%-22s %-6s %10d  %s\n", res.Invariant, res.Status, len(res.Violations), res.Note)
		}
	}
	for _, res := range slices.Concat(r.Results, r.EventLog, r.Liveness) {
		for i, v := range res.Violations {
			if i == shown {
				fmt.Fprintf(w, "\n... %d more %s violations\n", len(res.Violations)-shown, res.Invariant)
				break
			}
			fmt.Fprintf(w, "\n--- %s: %s", res.Invariant, v.Kind)
			if v.SKU != "" {
				fmt.Fprintf(w, " sku=%s", v.SKU)
			}
			fmt.Fprintf(w, "\n    %s\n", v.Detail)
			if len(v.Keys) > 0 {
				fmt.Fprintf(w, "    keys: %s\n", abbreviate(v.Keys, 8))
			}
			for _, line := range v.Trace {
				fmt.Fprintf(w, "    | %s\n", line)
			}
		}
	}
}

func abbreviate(keys []string, n int) string {
	if len(keys) <= n {
		return strings.Join(keys, ", ")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(keys[:n], ", "), len(keys)-n)
}
