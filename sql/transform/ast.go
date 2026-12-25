// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package transform

import "github.com/dolthub/vitess/go/vt/sqlparser"

// ASTContext provides metadata about the active sqlparser.SQLNode in an AST traversal.
type ASTContext struct {
	Node     sqlparser.SQLNode
	Parent   sqlparser.SQLNode
	ChildNum int
}

// ASTFunc transforms a sqlparser.SQLNode and reports whether the tree was modified.
type ASTFunc func(n sqlparser.SQLNode) (sqlparser.SQLNode, TreeIdentity, error)

// ASTSelectorFunc controls whether ASTWithSelector traverses into a child node.
// Returning false skips transforming that child subtree.
type ASTSelectorFunc func(c ASTContext) bool

// AST applies a transformation function to a sqlparser.SQLNode tree from the bottom up.
func AST(node sqlparser.SQLNode, f ASTFunc) (sqlparser.SQLNode, TreeIdentity, error) {
	return ASTWithSelector(node, nil, f)
}

// ASTWithSelector applies a transformation function to a sqlparser.SQLNode tree from the bottom up,
// skipping any child subtree for which selector returns false.
func ASTWithSelector(node sqlparser.SQLNode, s ASTSelectorFunc, f ASTFunc) (sqlparser.SQLNode, TreeIdentity, error) {
	if node == nil {
		return nil, SameTree, nil
	}

	tn, ok := node.(sqlparser.TransformableSQLNode)
	if !ok {
		return f(node)
	}

	children := tn.Children()
	if len(children) == 0 {
		return f(node)
	}

	var newChildren []sqlparser.SQLNode
	for i, child := range children {
		if child == nil {
			continue
		}

		if s != nil && !s(ASTContext{Node: child, Parent: node, ChildNum: i}) {
			continue
		}

		newChild, same, err := ASTWithSelector(child, s, f)
		if err != nil {
			return nil, SameTree, err
		}

		if !same {
			if newChildren == nil {
				newChildren = make([]sqlparser.SQLNode, len(children))
				copy(newChildren, children)
			}
			newChildren[i] = newChild
		}
	}

	sameC := SameTree
	if len(newChildren) > 0 {
		sameC = NewTree
		var err error
		node, err = tn.WithChildren(newChildren...)
		if err != nil {
			return nil, SameTree, err
		}
	}

	node, sameN, err := f(node)
	if err != nil {
		return nil, SameTree, err
	}

	return node, sameC && sameN, nil
}
