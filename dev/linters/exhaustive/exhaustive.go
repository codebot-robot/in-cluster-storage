// Copyright 2026 Google LLC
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

// Package exhaustive checks that type switches over sealed interfaces cover
// every member type declared in the same package.
package exhaustive

import (
	"go/ast"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

var Analyzer = &analysis.Analyzer{
	Name:     "exhaustive",
	Doc:      "checks that type switches over sealed interfaces cover every member type",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      run,
}

func run(pass *analysis.Pass) (any, error) {
	astInspector := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	membersByInterface := map[*types.TypeName][]*types.TypeName{}

	nodeFilter := []ast.Node{(*ast.TypeSwitchStmt)(nil)}
	astInspector.Preorder(nodeFilter, func(node ast.Node) {
		switchStatement := node.(*ast.TypeSwitchStmt)
		operand := switchOperand(switchStatement)
		if operand == nil {
			return
		}
		operandType := pass.TypesInfo.TypeOf(operand)
		if operandType == nil {
			return
		}
		named, ok := types.Unalias(operandType).(*types.Named)
		if !ok || named.Obj().Pkg() != pass.Pkg {
			return
		}
		interfaceType, ok := named.Underlying().(*types.Interface)
		if !ok || !isSealedInterface(interfaceType, pass.Pkg) {
			return
		}

		members, cached := membersByInterface[named.Obj()]
		if !cached {
			members = sealedMembers(pass.Pkg, interfaceType)
			membersByInterface[named.Obj()] = members
		}

		covered := coveredTypes(pass.TypesInfo, switchStatement.Body)
		var missing []string
		for _, member := range members {
			if !covered[member] {
				missing = append(missing, member.Name())
			}
		}
		if len(missing) > 0 {
			pass.Reportf(switchStatement.Switch, "non-exhaustive type switch on %s: missing %s", named.Obj().Name(), strings.Join(missing, ", "))
		}
	})
	return nil, nil
}

func switchOperand(statement *ast.TypeSwitchStmt) ast.Expr {
	switch assign := statement.Assign.(type) {
	case *ast.ExprStmt:
		if assertion, ok := assign.X.(*ast.TypeAssertExpr); ok {
			return assertion.X
		}
	case *ast.AssignStmt:
		if len(assign.Rhs) == 1 {
			if assertion, ok := assign.Rhs[0].(*ast.TypeAssertExpr); ok {
				return assertion.X
			}
		}
	}
	return nil
}

func isSealedInterface(interfaceType *types.Interface, currentPackage *types.Package) bool {
	for method := range interfaceType.Methods() {
		if !method.Exported() && method.Pkg() == currentPackage {
			return true
		}
	}
	return false
}

func sealedMembers(currentPackage *types.Package, interfaceType *types.Interface) []*types.TypeName {
	scope := currentPackage.Scope()
	var members []*types.TypeName
	for _, name := range scope.Names() {
		typeName, ok := scope.Lookup(name).(*types.TypeName)
		if !ok || typeName.IsAlias() {
			continue
		}
		named, ok := typeName.Type().(*types.Named)
		if !ok || named.TypeParams().Len() > 0 {
			continue
		}
		if _, isInterface := named.Underlying().(*types.Interface); isInterface {
			continue
		}
		if types.Implements(named, interfaceType) || types.Implements(types.NewPointer(named), interfaceType) {
			members = append(members, typeName)
		}
	}
	return members
}

func coveredTypes(typesInfo *types.Info, body *ast.BlockStmt) map[*types.TypeName]bool {
	covered := map[*types.TypeName]bool{}
	for _, statement := range body.List {
		clause, ok := statement.(*ast.CaseClause)
		if !ok {
			continue
		}
		for _, expression := range clause.List {
			caseType := typesInfo.TypeOf(expression)
			if caseType == nil {
				continue
			}
			caseType = types.Unalias(caseType)
			if pointer, ok := caseType.(*types.Pointer); ok {
				caseType = types.Unalias(pointer.Elem())
			}
			if named, ok := caseType.(*types.Named); ok {
				covered[named.Obj()] = true
			}
		}
	}
	return covered
}
