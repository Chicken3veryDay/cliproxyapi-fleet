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

// A save archives every top-level key the v8 layout does not know. A Config
// field the runtime reads must therefore be a v8 section or map to one, or the
// first management save silently switches it off.
func TestV8SaveKnowsEveryConfigRootTheRuntimeReads(t *testing.T) {
	allowed := v8AllowedRoots()
	mapped := map[string]bool{}
	for _, path := range v8Paths {
		mapped[strings.Split(path.old, ".")[0]] = true
	}
	for _, family := range v8KeyFamilies {
		mapped[family.old] = true
	}
	var unknown []string
	configType := reflect.TypeOf(Config{})
	var visit func(reflect.Type)
	visit = func(t reflect.Type) {
		for i := 0; i < t.NumField(); i++ {
			field := t.Field(i)
			if field.PkgPath != "" {
				continue
			}
			if field.Anonymous {
				visit(field.Type)
				continue
			}
			tag := strings.Split(field.Tag.Get("yaml"), ",")[0]
			if tag == "" || tag == "-" || allowed[tag] || mapped[tag] || v8RetiredRoots[tag] {
				continue
			}
			unknown = append(unknown, tag)
		}
	}
	visit(configType)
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
