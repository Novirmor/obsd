package taskfile_test

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type taskDoc struct {
	Tasks map[string]struct {
		Cmds      []any `yaml:"cmds"`
		Sources   []any `yaml:"sources"`
		Generates []any `yaml:"generates"`
	} `yaml:"tasks"`
}

func parseTaskfile(t *testing.T, path string) taskDoc {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc taskDoc
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("invalid Taskfile or duplicate key in %s: %v", path, err)
	}
	return doc
}

// Duplicate task keys are otherwise silently shadowed by Task's YAML parser.
func TestTaskfileHasUniqueKeysAndRunnableBenchmarks(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate test source")
	}
	root := filepath.Join(filepath.Dir(file), "..", "..")
	parseTaskfile(t, filepath.Join(root, "Taskfile.yml"))

	includes, err := filepath.Glob(filepath.Join(root, "taskfiles", "*.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(includes) == 0 {
		t.Fatal("expected included taskfiles under taskfiles/*.yml")
	}
	for _, p := range includes {
		parseTaskfile(t, p)
	}

	perfDoc := parseTaskfile(t, filepath.Join(root, "taskfiles", "perf.yml"))
	for name, want := range map[string]string{
		"micro": "go test",
		"stack": "./bin/obsbench",
	} {
		task, ok := perfDoc.Tasks[name]
		if !ok {
			t.Errorf("missing perf task %q", name)
			continue
		}
		found := false
		for _, cmd := range task.Cmds {
			if text, ok := cmd.(string); ok && strings.Contains(text, want) {
				found = true
			}
			if command, ok := cmd.(map[string]any); ok {
				if text, ok := command["cmd"].(string); ok && strings.Contains(text, want) {
					found = true
				}
			}
		}
		if !found {
			t.Errorf("perf task %q does not run %q", name, want)
		}
		if len(task.Sources) != 0 || len(task.Generates) != 0 {
			t.Errorf("perf task %q may skip benchmark execution due to sources/generates", name)
		}
	}
}

// Every Go package with tests belongs to a level: test:unit or
// test:integration list their packages by hand, so a new package is
// otherwise tested by nothing. The Docker-only e2e suite (L4) and the
// separate compliance module are excluded.
func TestEveryTestPackageHasALevel(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..")
	doc := parseTaskfile(t, filepath.Join(root, "taskfiles", "test.yml"))
	var patterns []string
	for _, name := range []string{"unit", "integration"} {
		for _, c := range doc.Tasks[name].Cmds {
			cmd, _ := c.(string)
			for _, f := range strings.Fields(cmd) {
				if strings.HasPrefix(f, "./") {
					patterns = append(patterns, strings.TrimPrefix(f, "./"))
				}
			}
		}
	}
	covered := func(dir string) bool {
		for _, p := range patterns {
			if base, ok := strings.CutSuffix(p, "..."); ok {
				if strings.HasPrefix(dir+"/", base) {
					return true
				}
			} else if dir+"/" == p {
				return true
			}
		}
		return false
	}
	skip := map[string]bool{".git": true, "bench": true, "test/e2e": true, "test/compliance": true}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		if d.IsDir() && skip[filepath.ToSlash(rel)] {
			return filepath.SkipDir
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), "_test.go") {
			if dir := filepath.ToSlash(filepath.Dir(rel)); !covered(dir) {
				t.Errorf("%s has tests but is in neither test:unit nor test:integration", dir)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
