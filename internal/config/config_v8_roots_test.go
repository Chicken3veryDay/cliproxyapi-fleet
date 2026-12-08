package config

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// Config fields the v8 layout retires on purpose: a save archives them as
// comments because the runtime no longer acts on them.
var v8RetiredRoots = map[string]bool{}

// yamlFieldKey is the key yaml.v3 reads a struct field from, and whether the
// field is inlined into its parent.
func yamlFieldKey(field reflect.StructField) (string, bool) {
	name, opts, _ := strings.Cut(field.Tag.Get("yaml"), ",")
	if name == "-" {
		return "", false
	}
	if field.Anonymous || strings.Contains(","+opts+",", ",inline,") {
		return "", true
	}
	if name == "" {
		name = strings.ToLower(field.Name)
	}
	return name, false
}

// v8LegacyPathMapped reports whether a save moves the legacy path to a v8 one.
func v8LegacyPathMapped(path string) bool {
	for _, mapping := range v8Paths {
		if path == mapping.old || strings.HasPrefix(path, mapping.old+".") {
			return true
		}
	}
	return false
}

// unmappedV8Leaves lists the leaf paths under prefix that no v8 path covers.
func unmappedV8Leaves(t reflect.Type, prefix string) []string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if v8LegacyPathMapped(prefix) {
		return nil
	}
	if t.Kind() != reflect.Struct {
		return []string{prefix}
	}
	var out []string
	exported := false
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		if field.PkgPath != "" {
			continue
		}
		exported = true
		key, inline := yamlFieldKey(field)
		switch {
		case inline:
			out = append(out, unmappedV8Leaves(field.Type, prefix)...)
		case key != "":
			out = append(out, unmappedV8Leaves(field.Type, prefix+"."+key)...)
		}
	}
	if !exported {
		return []string{prefix}
	}
	return out
}

// A save archives every top-level key the v8 layout does not know, and moves a
// legacy root only field by field. A Config field the runtime reads must
// therefore be a v8 section or map to one in full, or the first management
// save silently switches it off.
func TestV8SaveKnowsEveryConfigRootTheRuntimeReads(t *testing.T) {
	allowed := v8AllowedRoots()
	families := map[string]bool{}
	for _, family := range v8KeyFamilies {
		families[family.old] = true
	}
	var unknown []string
	var visit func(reflect.Type)
	visit = func(t reflect.Type) {
		for i := 0; i < t.NumField(); i++ {
			field := t.Field(i)
			if field.PkgPath != "" {
				continue
			}
			key, inline := yamlFieldKey(field)
			if inline {
				visit(field.Type)
				continue
			}
			if key == "" || allowed[key] || families[key] || v8RetiredRoots[key] {
				continue
			}
			unknown = append(unknown, unmappedV8Leaves(field.Type, key)...)
		}
	}
	visit(reflect.TypeOf(Config{}))
	sort.Strings(unknown)
	if len(unknown) > 0 {
		t.Fatalf("a management save would archive these Config fields: %v", unknown)
	}
}

func TestV8SaveKeepsTheConcurrencyQueue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	raw := `config-version: 8
server:
    host: 127.0.0.1
    port: 20128
concurrency-queue:
    providers:
        devin:
            shared-pool: devin-user
    coordinator:
        url: http://127.0.0.1:20140
        key: peer-key
        holder: desktop
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConcurrencyQueue.Coordinator.URL != "http://127.0.0.1:20140" {
		t.Fatalf("top-level concurrency-queue not read: %+v", cfg.ConcurrencyQueue)
	}
	if err = SaveConfigPreserveComments(path, cfg, true); err != nil {
		t.Fatal(err)
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(saved), "# concurrency-queue:") {
		t.Fatalf("the save archived the concurrency queue:\n%s", saved)
	}
	if err = ValidateV8Config(saved); err != nil {
		t.Fatalf("the saved file is not valid v8: %v\n%s", err, saved)
	}
	again, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	queue := again.ConcurrencyQueue
	if queue.Coordinator.URL != "http://127.0.0.1:20140" || queue.Coordinator.Key != "peer-key" ||
		queue.Coordinator.Holder != "desktop" || queue.Providers["devin"].SharedPool != "devin-user" {
		t.Fatalf("the saved file lost the concurrency queue: %+v\n%s", queue, saved)
	}
}

// commentedV8TemplateSections returns each commented top-level section of the
// v8 template, uncommented, by name. The legacy reference at the end is not
// part of the template.
func commentedV8TemplateSections(template string) map[string]string {
	sections := map[string]string{}
	var name string
	var block []string
	flush := func() {
		if name != "" {
			sections[name] = strings.Join(block, "\n") + "\n"
		}
		name, block = "", nil
	}
	for _, line := range strings.Split(template, "\n") {
		if strings.HasPrefix(line, "# Legacy compatibility reference") {
			break
		}
		head := strings.TrimPrefix(line, "# ")
		if head != line && strings.HasSuffix(head, ":") && !strings.ContainsAny(head, " \t#") {
			flush()
			name, block = strings.TrimSuffix(head, ":"), []string{head}
			continue
		}
		if name != "" && (line == "#" || strings.HasPrefix(line, "#  ")) {
			block = append(block, strings.TrimPrefix(line, "# "))
			if line == "#" {
				block[len(block)-1] = ""
			}
			continue
		}
		flush()
	}
	flush()
	return sections
}

// Uncommenting an optional section of the v8 template must give a valid v8
// file, so the template never shows a key the v8 writer rejects.
func TestV8TemplateCommentedSectionsAreValidV8(t *testing.T) {
	template, err := os.ReadFile(filepath.Join("..", "..", "config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	sections := commentedV8TemplateSections(string(template))
	if _, ok := sections["credentials"]; !ok {
		t.Fatalf("no commented credentials section found; sections: %v", reflect.ValueOf(sections).MapKeys())
	}
	names := make([]string, 0, len(sections))
	for name := range sections {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if errValidate := ValidateV8Config([]byte("config-version: 8\n" + sections[name])); errValidate != nil {
			t.Errorf("uncommented template section %s is not valid v8: %v", name, errValidate)
		}
	}
}
