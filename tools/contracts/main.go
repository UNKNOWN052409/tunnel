// Command contracts enforces repository policies formerly repeated in agent prose.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

func command(root string, args ...string) ([]byte, error) {
	c := exec.Command("go", args...)
	c.Dir = root
	c.Stderr = os.Stderr
	return c.Output()
}

// surface compares source declarations; compilation checks their semantics separately.
func surface(root string) (map[string]string, error) {
	result := map[string]string{}
	fset := token.NewFileSet()
	err := filepath.WalkDir(filepath.Join(root, "pkg"), func(file string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			return err
		}
		source, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, file)
		if err != nil {
			return err
		}
		record := func(name string, node ast.Node) error {
			var b bytes.Buffer
			if err := format.Node(&b, fset, node); err != nil {
				return err
			}
			declaration := b.String()
			if group, ok := node.(*ast.GenDecl); ok && group.Tok == token.CONST {
				declaration = fmt.Sprintf("const-group-sha256:%x", sha256.Sum256(b.Bytes()))
			}
			result[filepath.ToSlash(relative)+":"+name] = declaration
			return nil
		}
		for _, declaration := range source.Decls {
			switch d := declaration.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				name := d.Name.Name
				if d.Recv != nil {
					var recv bytes.Buffer
					if err := format.Node(&recv, fset, d.Recv.List[0].Type); err != nil {
						return err
					}
					name = recv.String() + "." + name
				}
				d.Body = nil
				if err := record(name, d); err != nil {
					return err
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if !s.Name.IsExported() {
							continue
						}
						if structure, ok := s.Type.(*ast.StructType); ok {
							public := []*ast.Field{}
							for _, field := range structure.Fields.List {
								if len(field.Names) == 0 {
									public = append(public, field)
								} else {
									for _, name := range field.Names {
										if name.IsExported() {
											copy := *field
											copy.Names = []*ast.Ident{name}
											public = append(public, &copy)
										}
									}
								}
							}
							structure.Fields.List = public
						}
						if err := record(s.Name.Name, s); err != nil {
							return err
						}
					case *ast.ValueSpec:
						for _, name := range s.Names {
							if name.IsExported() {
								var node ast.Node = s
								// iota and implicit values depend on all preceding declarations.
								if d.Tok == token.CONST {
									node = d
								}
								if err := record(name.Name, node); err != nil {
									return err
								}
							}
						}
					}
				}
			}
		}
		return nil
	})
	return result, err
}

// apiEvolutionPolicy authorizes exact reviewed transitions, never a new baseline.
// Hashes cover the UTF-8 declarations returned by surface, without a final newline.
type apiEvolutionPolicy struct {
	SchemaVersion  int            `json:"schema_version"`
	BaselineSHA256 string         `json:"baseline_sha256"`
	Evolutions     []apiEvolution `json:"evolutions"`
}

type apiEvolution struct {
	Symbol              string `json:"symbol"`
	Kind                string `json:"kind"`
	BeforeSHA256        string `json:"before_sha256"`
	AfterSHA256         string `json:"after_sha256"`
	Reason              string `json:"reason"`
	CompatibilityImpact string `json:"compatibility_impact"`
	ExpiresAt           string `json:"expires_at,omitempty"`
}

func declarationSHA256(declaration string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(declaration)))
}

func readAPIEvolutionPolicy(root string) (*apiEvolutionPolicy, error) {
	data, err := os.ReadFile(filepath.Join(root, "audit", "api-evolution.json"))
	if os.IsNotExist(err) {
		// Without a policy, every baseline declaration still requires exact equality.
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var policy apiEvolutionPolicy
	if err := decoder.Decode(&policy); err != nil {
		return nil, fmt.Errorf("API evolution policy: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("API evolution policy: unexpected trailing JSON (error: %v)", err)
	}
	return &policy, nil
}

type apiEvolutionField struct {
	name, declaration string
	embedded          bool
}

func structDeclarationFields(declaration string) (string, []apiEvolutionField, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "evolution.go", "package evolution\ntype "+declaration, 0)
	if err != nil {
		return "", nil, err
	}
	if len(file.Decls) != 1 {
		return "", nil, fmt.Errorf("expected one struct declaration")
	}
	group, ok := file.Decls[0].(*ast.GenDecl)
	if !ok || group.Tok != token.TYPE || len(group.Specs) != 1 {
		return "", nil, fmt.Errorf("expected one struct type")
	}
	spec, ok := group.Specs[0].(*ast.TypeSpec)
	if !ok || spec.Assign.IsValid() || spec.TypeParams != nil {
		return "", nil, fmt.Errorf("aliases and generic types require separate API review")
	}
	structure, ok := spec.Type.(*ast.StructType)
	if !ok {
		return "", nil, fmt.Errorf("only additive struct fields can be reviewed by this policy")
	}
	fields := []apiEvolutionField{}
	seen := map[string]bool{}
	for _, field := range structure.Fields.List {
		var fieldType bytes.Buffer
		if err := format.Node(&fieldType, fset, field.Type); err != nil {
			return "", nil, err
		}
		if len(field.Names) > 1 {
			return "", nil, fmt.Errorf("expected split canonical struct fields")
		}
		name := "embedded:" + fieldType.String()
		if len(field.Names) == 1 {
			name = field.Names[0].Name
			if !field.Names[0].IsExported() {
				return "", nil, fmt.Errorf("expected exported struct field: %s", name)
			}
		}
		if seen[name] {
			return "", nil, fmt.Errorf("duplicate struct field: %s", name)
		}
		seen[name] = true
		tag := ""
		if field.Tag != nil {
			tag = field.Tag.Value
		}
		fields = append(fields, apiEvolutionField{
			name: name, declaration: fieldType.String() + " " + tag, embedded: len(field.Names) == 0,
		})
	}
	return spec.Name.Name, fields, nil
}

func checkAdditiveStructEvolution(before, after string) error {
	beforeName, beforeFields, err := structDeclarationFields(before)
	if err != nil {
		return fmt.Errorf("baseline struct: %w", err)
	}
	afterName, afterFields, err := structDeclarationFields(after)
	if err != nil {
		return fmt.Errorf("current struct: %w", err)
	}
	if beforeName != afterName {
		return fmt.Errorf("struct name changed")
	}
	original := map[string]apiEvolutionField{}
	for _, field := range beforeFields {
		original[field.name] = field
	}
	next := 0
	added := 0
	for _, field := range afterFields {
		if expected, exists := original[field.name]; exists {
			if field != expected {
				return fmt.Errorf("existing field type or tag changed: %s", field.name)
			}
			if next >= len(beforeFields) || beforeFields[next].name != field.name {
				return fmt.Errorf("existing field removed or reordered before: %s", field.name)
			}
			next++
		} else {
			if field.embedded {
				return fmt.Errorf("new embedded field requires separate API review: %s", field.name)
			}
			added++
		}
	}
	if next != len(beforeFields) {
		return fmt.Errorf("existing field removed: %s", beforeFields[next].name)
	}
	if added == 0 {
		return fmt.Errorf("review must add at least one exported field")
	}
	return nil
}

func checkAPIEvolution(review apiEvolution, before, after string, now time.Time) error {
	if review.Kind != "additive_struct_fields" {
		return fmt.Errorf("unsupported evolution kind: %q", review.Kind)
	}
	if strings.TrimSpace(review.Reason) == "" || strings.TrimSpace(review.CompatibilityImpact) == "" {
		return fmt.Errorf("reason and compatibility impact are required")
	}
	if review.ExpiresAt != "" {
		expires, err := time.Parse(time.RFC3339, review.ExpiresAt)
		if err != nil {
			return fmt.Errorf("invalid review expiry: %w", err)
		}
		if !now.Before(expires) {
			return fmt.Errorf("review expired at %s", review.ExpiresAt)
		}
	}
	if review.BeforeSHA256 != declarationSHA256(before) {
		return fmt.Errorf("before declaration SHA-256 does not match baseline")
	}
	if review.AfterSHA256 != declarationSHA256(after) {
		return fmt.Errorf("after declaration SHA-256 does not match current source")
	}
	if before == after {
		return fmt.Errorf("stale review: current declaration equals baseline")
	}
	return checkAdditiveStructEvolution(before, after)
}

func publicAPIFailures(original, current map[string]string, baselineSHA256 string, policy *apiEvolutionPolicy, now time.Time) []string {
	failures := []string{}
	approved := map[string]bool{}
	if policy != nil {
		validPolicy := true
		if policy.SchemaVersion != 1 {
			failures = append(failures, "API evolution policy: unsupported schema version")
			validPolicy = false
		}
		if policy.BaselineSHA256 != baselineSHA256 {
			failures = append(failures, "API evolution policy: baseline file SHA-256 mismatch")
			validPolicy = false
		}
		seen := map[string]bool{}
		for _, review := range policy.Evolutions {
			if seen[review.Symbol] {
				failures = append(failures, "API evolution policy: duplicate symbol: "+review.Symbol)
				delete(approved, review.Symbol)
				continue
			}
			seen[review.Symbol] = true
			before, baselineExists := original[review.Symbol]
			after, currentExists := current[review.Symbol]
			if !baselineExists || !currentExists {
				failures = append(failures, "API evolution policy: symbol missing from baseline or current source: "+review.Symbol)
				continue
			}
			if err := checkAPIEvolution(review, before, after, now); err != nil {
				failures = append(failures, "API evolution policy: "+review.Symbol+": "+err.Error())
				continue
			}
			if validPolicy {
				approved[review.Symbol] = true
			}
		}
	}
	for symbol, before := range original {
		if after, exists := current[symbol]; (!exists || before != after) && !approved[symbol] {
			failures = append(failures, "public API changed: "+symbol)
		}
	}
	sort.Strings(failures)
	return failures
}

func check(root, baseline string, write bool) error {
	modules, err := command(root, "list", "-m", "all")
	if err != nil {
		return err
	}
	if len(strings.Fields(string(modules))) != 1 {
		return fmt.Errorf("stdlib-only policy: unexpected modules: %s", modules)
	}
	api, err := surface(root)
	if err != nil {
		return err
	}
	if write {
		data, err := json.MarshalIndent(api, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(baseline, append(data, '\n'), 0644)
	}
	data, err := os.ReadFile(baseline)
	if err != nil {
		return err
	}
	var original map[string]string
	if err := json.Unmarshal(data, &original); err != nil {
		return err
	}
	formatDebt := map[string]string{}
	debtFile, err := os.ReadFile(filepath.Join(root, "audit", "format-debt.json"))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if err == nil {
		if err := json.Unmarshal(debtFile, &formatDebt); err != nil {
			return err
		}
	}
	failures := []string{}
	dead, err := deadCandidates(root)
	if err != nil {
		return err
	}
	for _, candidate := range dead {
		failures = append(failures, "unreferenced private function: "+candidate.Path+":"+candidate.Name)
	}
	policy, err := readAPIEvolutionPolicy(root)
	if err != nil {
		return err
	}
	failures = append(failures, publicAPIFailures(original, api, fmt.Sprintf("%x", sha256.Sum256(data)), policy, time.Now())...)
	err = filepath.WalkDir(root, func(file string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && (strings.HasPrefix(entry.Name(), ".") && file != root || entry.Name() == "artifacts") {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(file, ".go") {
			return nil
		}
		source, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		originalHash := fmt.Sprintf("%x", sha256.Sum256(source))
		// Preserve existing Windows line endings; formatting is otherwise canonical.
		source = bytes.ReplaceAll(source, []byte("\r\n"), []byte("\n"))
		formatted, err := format.Source(source)
		if err != nil {
			return err
		}
		if !bytes.Equal(source, formatted) {
			relative, err := filepath.Rel(root, file)
			if err != nil {
				return err
			}
			if formatDebt[filepath.ToSlash(relative)] != originalHash {
				failures = append(failures, "gofmt: "+file)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if rootText, err := os.ReadFile(filepath.Join(root, "AGENTS.md")); err == nil && len(rootText) > 800 {
		failures = append(failures, "AGENTS.md exceeds 800-byte context budget")
	}
	sort.Strings(failures)
	if len(failures) != 0 {
		return fmt.Errorf("%s", strings.Join(failures, "\n"))
	}
	fmt.Printf("contracts passed: stdlib-only, no new formatting debt, %d baseline declarations checked against exact declarations or reviewed evolution pins, no unreferenced private function candidates, root context budget\n", len(original))
	return nil
}

func main() {
	root := flag.String("root", ".", "source checkout")
	baseline := flag.String("baseline", "audit/public-api.json", "source-level public API baseline")
	write := flag.Bool("write-baseline", false, "explicitly generate a new public API baseline")
	dead := flag.Bool("dead-list", false, "list unreferenced private declaration candidates without deleting")
	flag.Parse()
	if *dead {
		candidates, err := deadCandidates(*root)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		_ = json.NewEncoder(os.Stdout).Encode(candidates)
		return
	}
	if err := check(*root, *baseline, *write); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
