package periscopiq

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestProductionSourcesAvoidPersistenceAndIdentityAPIs(t *testing.T) {
	files := productionGoFiles(t)
	for _, path := range files {
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if violations := forbiddenAPIs(path, source); len(violations) > 0 {
			t.Errorf("%s uses forbidden API(s): %s", path, strings.Join(violations, ", "))
		}
	}

	planted := []struct {
		name   string
		source string
	}{
		{name: "os.WriteFile", source: `package planted
import "os"
func persistIdentifier() {
	_ = os.WriteFile("device-id", []byte("id"), 0600)
}`},
		{name: "cookie jar", source: `package planted
import "net/http/cookiejar"
var _ = cookiejar.New`},
		{name: "localStorage", source: `package planted
var localStorage any`},
	}
	for _, sample := range planted {
		t.Run(sample.name, func(t *testing.T) {
			if violations := forbiddenAPIs("planted.go", []byte(sample.source)); len(violations) == 0 {
				t.Fatalf("policy guard did not detect the planted %s API", sample.name)
			}
		})
	}
	if violations := forbiddenAPIs("http-client.go", []byte(`package planted
import "net/http"
var _ = &http.Client{}`)); len(violations) != 0 {
		t.Fatalf("ordinary HTTP client was flagged: %s", strings.Join(violations, ", "))
	}
}

func productionGoFiles(t *testing.T) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && path != "." && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "vendor") {
			return filepath.SkipDir
		}
		if !entry.IsDir() && strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func forbiddenAPIs(filename string, source []byte) []string {
	file, err := parser.ParseFile(token.NewFileSet(), filename, source, 0)
	if err != nil {
		return []string{"unparseable Go source: " + err.Error()}
	}

	imports := make(map[string]string)
	var violations []string
	for _, item := range file.Imports {
		path, err := strconv.Unquote(item.Path.Value)
		if err != nil {
			continue
		}
		name := filepath.Base(path)
		if item.Name != nil {
			name = item.Name.Name
		}
		imports[name] = path
		switch path {
		case "net/http/cookiejar", "os/user":
			violations = append(violations, path)
		}
	}

	persistenceFunctions := map[string]bool{
		"Create": true, "CreateTemp": true, "OpenFile": true, "WriteFile": true,
	}
	ast.Inspect(file, func(node ast.Node) bool {
		switch item := node.(type) {
		case *ast.Ident:
			if item.Name == "localStorage" {
				violations = append(violations, "localStorage")
			}
		case *ast.SelectorExpr:
			if packageName, ok := item.X.(*ast.Ident); ok {
				path := imports[packageName.Name]
				if path == "os" && (persistenceFunctions[item.Sel.Name] || item.Sel.Name == "Hostname") {
					violations = append(violations, "os."+item.Sel.Name)
				}
				if path == "io/ioutil" && (item.Sel.Name == "WriteFile" || item.Sel.Name == "TempFile") {
					violations = append(violations, "ioutil."+item.Sel.Name)
				}
			}
			if item.Sel.Name == "AddCookie" || item.Sel.Name == "SetCookie" || item.Sel.Name == "SetCookies" {
				violations = append(violations, item.Sel.Name)
			}
		case *ast.CompositeLit:
			if typeName, ok := item.Type.(*ast.SelectorExpr); ok {
				if packageName, ok := typeName.X.(*ast.Ident); ok && imports[packageName.Name] == "net/http" && typeName.Sel.Name == "Client" {
					for _, element := range item.Elts {
						if field, ok := element.(*ast.KeyValueExpr); ok {
							if key, ok := field.Key.(*ast.Ident); ok && key.Name == "Jar" {
								violations = append(violations, "http.Client.Jar")
							}
						}
					}
				}
			}
		}
		return true
	})

	return violations
}
