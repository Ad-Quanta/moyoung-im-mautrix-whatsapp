package database

import "testing"

func TestConfiguredDatabaseSchemaUsesEnvironment(t *testing.T) {
	t.Setenv("WHATSAPP_BRIDGE_SCHEMA", "")
	if _, err := configuredDatabaseSchema("custom_bridge"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WHATSAPP_BRIDGE_SCHEMA", "bridge_override")
	schema, err := configuredDatabaseSchema("custom_bridge")
	if err != nil {
		t.Fatal(err)
	}
	if schema != "bridge_override" {
		t.Fatalf("schema=%q", schema)
	}
}
