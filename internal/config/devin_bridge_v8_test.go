package config

import "testing"

func TestDevinBridgeAndConcurrencyQueueSurviveV8Migration(t *testing.T) {
	legacy := []byte(`port: 8317
api-keys: [k]
concurrency-queue:
  providers:
    devin:
      shared-pool: devin-user
devin-bridge:
  enabled: true
  free-only: true
  cdp-url: none
  local-storage-dir: ~/.config/net.imput.helium/Default/Local Storage/leveldb
  max-creates-per-hour: 12
  failed-ticket-ttl: 2h
  orgs:
    - name: a
      org-id: org-1
      api-key: apk_x
`)
	migrated, changed, err := NormalizeConfigLayout(legacy, true)
	if err != nil || !changed {
		t.Fatalf("migrate: changed=%v err=%v", changed, err)
	}
	if errValidate := ValidateV8Config(migrated); errValidate != nil {
		t.Fatalf("migrated config is not valid v8: %v\n%s", errValidate, migrated)
	}
	cfg, err := ParseConfigBytes(migrated)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.DevinBridge.Enabled || !cfg.DevinBridge.FreeOnly || cfg.DevinBridge.CDPURL != "none" || cfg.DevinBridge.LocalStorageDir == "" || len(cfg.DevinBridge.Orgs) != 1 || cfg.DevinBridge.Orgs[0].APIKey != "apk_x" {
		t.Fatalf("devin-bridge lost in migration: %+v\n%s", cfg.DevinBridge, migrated)
	}
	if cfg.DevinBridge.MaxCreatesPerHour != 12 || cfg.DevinBridge.FailedTicketTTL.Hours() != 2 {
		t.Fatalf("devin-bridge limits lost: %+v", cfg.DevinBridge)
	}
	if cfg.ConcurrencyQueue.Providers["devin"].SharedPool != "devin-user" {
		t.Fatalf("concurrency-queue lost in migration:\n%s", migrated)
	}

	v8 := []byte(`config-version: 8
access:
  api-keys: [k]
credentials:
  concurrency-queue:
    providers:
      devin:
        shared-pool: devin-user
upstream:
  devin-bridge:
    enabled: true
    orgs:
      - {name: a, org-id: org-1, api-key: apk_x}
`)
	if errValidate := ValidateV8Config(v8); errValidate != nil {
		t.Fatalf("v8 layout rejected: %v", errValidate)
	}
	cfg, err = ParseConfigBytes(v8)
	if err != nil || !cfg.DevinBridge.Enabled || cfg.ConcurrencyQueue.Providers["devin"].SharedPool != "devin-user" {
		t.Fatalf("v8 layout not loaded: %+v %v", cfg.DevinBridge, err)
	}
}
