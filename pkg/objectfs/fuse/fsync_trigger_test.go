/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package fuse

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

func TestFUSEFsyncRequestsSetTrigger(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package directory: %v", err)
	}

	fileSet := token.NewFileSet()
	var parsedFiles []*ast.File
	triggerParameterPositions := make(map[string][]int)

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		parsedFile, err := parser.ParseFile(fileSet, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		parsedFiles = append(parsedFiles, parsedFile)
		for _, declaration := range parsedFile.Decls {
			functionDeclaration, ok := declaration.(*ast.FuncDecl)
			if !ok {
				continue
			}
			positions, _ := syncTriggerParameters(functionDeclaration.Type.Params)
			if len(positions) > 0 {
				triggerParameterPositions[functionDeclaration.Name.Name] = positions
			}
		}
	}

	fsyncRequests := 0
	for _, parsedFile := range parsedFiles {
		for _, declaration := range parsedFile.Decls {
			var enclosingTriggerParameters map[string]bool
			if functionDeclaration, ok := declaration.(*ast.FuncDecl); ok {
				_, enclosingTriggerParameters = syncTriggerParameters(functionDeclaration.Type.Params)
			}
			ast.Inspect(declaration, func(node ast.Node) bool {
				switch typed := node.(type) {
				case *ast.SelectorExpr:
					if typed.Sel.Name == "FsyncRequest_SYNC_TRIGGER_UNSPECIFIED" {
						t.Errorf("%s: must not reference SYNC_TRIGGER_UNSPECIFIED", fileSet.Position(typed.Pos()))
					}
				case *ast.CompositeLit:
					if identifierName(typed.Type) != "FsyncRequest" {
						return true
					}
					fsyncRequests++
					position := fileSet.Position(typed.Pos())
					triggerValue, found := findFieldValue(typed, "Trigger")
					if !found {
						t.Errorf("%s: FsyncRequest omits Trigger", position)
					} else if !isExplicitSyncTrigger(triggerValue, enclosingTriggerParameters) {
						t.Errorf("%s: FsyncRequest Trigger must be a named non-UNSPECIFIED SyncTrigger", position)
					}
				case *ast.CallExpr:
					callee := identifierName(typed.Fun)
					for _, index := range triggerParameterPositions[callee] {
						if index < len(typed.Args) && !isExplicitSyncTrigger(typed.Args[index], enclosingTriggerParameters) {
							t.Errorf("%s: call to %s passes non-explicit SyncTrigger", fileSet.Position(typed.Pos()), callee)
						}
					}
				}
				return true
			})
		}
	}

	if fsyncRequests != 3 {
		t.Fatalf("found %d FsyncRequest literals, expected 3 (Fsync, FsyncDir, ENOSPC drain)", fsyncRequests)
	}
}

func syncTriggerParameters(fields *ast.FieldList) ([]int, map[string]bool) {
	if fields == nil {
		return nil, nil
	}
	var positions []int
	var names map[string]bool
	index := 0
	for _, field := range fields.List {
		count := len(field.Names)
		if count == 0 {
			count = 1
		}
		if identifierName(field.Type) == "FsyncRequest_SyncTrigger" {
			for offset := 0; offset < count; offset++ {
				positions = append(positions, index+offset)
			}
			if len(field.Names) > 0 {
				if names == nil {
					names = make(map[string]bool)
				}
				for _, identifier := range field.Names {
					names[identifier.Name] = true
				}
			}
		}
		index += count
	}
	return positions, names
}

func identifierName(expression ast.Expr) string {
	switch typed := expression.(type) {
	case *ast.Ident:
		return typed.Name
	case *ast.SelectorExpr:
		return typed.Sel.Name
	default:
		return ""
	}
}

func findFieldValue(literal *ast.CompositeLit, fieldName string) (ast.Expr, bool) {
	for _, element := range literal.Elts {
		keyValue, ok := element.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := keyValue.Key.(*ast.Ident); ok && key.Name == fieldName {
			return keyValue.Value, true
		}
	}
	return nil, false
}

func isExplicitSyncTrigger(expression ast.Expr, triggerParameters map[string]bool) bool {
	switch typed := expression.(type) {
	case *ast.SelectorExpr:
		return strings.HasPrefix(typed.Sel.Name, "FsyncRequest_SYNC_TRIGGER_") &&
			typed.Sel.Name != "FsyncRequest_SYNC_TRIGGER_UNSPECIFIED"
	case *ast.Ident:
		return triggerParameters[typed.Name]
	default:
		return false
	}
}
