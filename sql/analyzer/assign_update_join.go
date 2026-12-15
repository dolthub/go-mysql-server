package analyzer

import (
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// modifyUpdateExprsForJoin searches for a JOIN for UPDATE query and updates the child of the original update
// node to use a plan.UpdateJoin node as a child.
func modifyUpdateExprsForJoin(ctx *sql.Context, a *Analyzer, n sql.Node, scope *plan.Scope, sel RuleSelector, qFlags *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	switch n := n.(type) {
	case *plan.Update:
		us, ok := n.Child.(*plan.UpdateSource)
		if !ok {
			return n, transform.SameTree, nil
		}

		var jn sql.Node
		transform.InspectWithOpaque(ctx, us, func(ctx *sql.Context, node sql.Node) bool {
			switch node.(type) {
			case *plan.JoinNode:
				jn = node
				return false
			default:
				return true
			}
		})

		if jn == nil {
			return n, transform.SameTree, nil
		}

		updateTargets, err := getUpdateTargetsByTable(ctx, us, jn, n.IsJoin)
		if err != nil {
			return nil, transform.SameTree, err
		}

		uj := plan.NewUpdateJoin(updateTargets, us)
		ret, err := n.WithChildren(ctx, uj)
		if err != nil {
			return nil, transform.SameTree, err
		}

		return ret, transform.NewTree, nil
	}

	return n, transform.SameTree, nil
}

// getUpdateTargetsByTable maps a set of table names and aliases to their corresponding update target Node
func getUpdateTargetsByTable(ctx *sql.Context, node sql.Node, ij sql.Node, isJoin bool) (map[string]sql.Node, error) {
	// Targets are found by table id, not by name: rewrites such as replaceSubqueries can give another table source
	// the name of a target.
	sources := plan.GetTableSourcesById(ij)

	updateTargets := make(map[string]sql.Node)
	for tableToBeUpdated, id := range plan.GetUpdateTargetIds(ctx, node) {
		source, ok := sources[id]
		if !ok {
			return nil, sql.ErrNonUpdatableTable.New(tableToBeUpdated, "UPDATE")
		}
		resolvedTable := getResolvedTable(ctx, source)
		if resolvedTable == nil {
			return nil, sql.ErrNonUpdatableTable.New(tableToBeUpdated, "UPDATE")
		}

		var table = resolvedTable.UnderlyingTable()

		// If there is no UpdatableTable for a table being updated, error out
		updatable, ok := table.(sql.UpdatableTable)
		if !ok && updatable == nil {
			return nil, sql.ErrNonUpdatableTable.New(tableToBeUpdated, "UPDATE")
		}

		keyless := sql.IsKeyless(updatable.Schema(ctx))
		if keyless && isJoin {
			return nil, sql.ErrUnsupportedFeature.New("error: keyless tables unsupported for UPDATE JOIN")
		}

		updateTargets[tableToBeUpdated] = resolvedTable
	}

	return updateTargets, nil
}
