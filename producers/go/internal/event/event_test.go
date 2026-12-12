package event

import (
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

const schemaPath = "../../../../contracts/transaction.v1.schema.json"

func compileSchema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	raw, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	c := jsonschema.NewCompiler()
	c.AssertFormat = true
	if err := c.AddResource("contract.json", strings.NewReader(string(raw))); err != nil {
		t.Fatal(err)
	}
	s, err := c.Compile("contract.json")
	if err != nil {
		t.Fatalf("compile schema: %v", err)
	}
	return s
}

// EVT-AC1: 10,000 generated events all validate against the JSON Schema.
func TestEVT_AC1_EventsConformToSchema(t *testing.T) {
	schema := compileSchema(t)
	g := NewGenerator(1, 0.05)
	for i := 0; i < 10000; i++ {
		payload, err := json.Marshal(g.Next())
		if err != nil {
			t.Fatal(err)
		}
		var doc interface{}
		if err := json.Unmarshal(payload, &doc); err != nil {
			t.Fatal(err)
		}
		if err := schema.Validate(doc); err != nil {
			t.Fatalf("event %d violates schema: %v\n%s", i, err, payload)
		}
	}
}

// EVT-AC1 (negative): the schema rejects an event with a missing required field.
func TestEVT_AC1_SchemaRejectsMissingField(t *testing.T) {
	schema := compileSchema(t)
	doc := map[string]interface{}{"event_id": "x"}
	if err := schema.Validate(doc); err == nil {
		t.Fatal("expected validation error for incomplete event")
	}
}

// EVT-AC2: the dirty-record rate is within +/-2 pp of the configured rate.
func TestEVT_AC2_DirtyRate(t *testing.T) {
	for _, rate := range []float64{0, 0.05, 0.2} {
		g := NewGenerator(7, rate)
		dirty := 0
		const n = 10000
		for i := 0; i < n; i++ {
			if g.Next().Violates() {
				dirty++
			}
		}
		got := float64(dirty) / n
		if math.Abs(got-rate) > 0.02 {
			t.Errorf("rate %.2f: observed %.4f, outside +/-0.02", rate, got)
		}
	}
}

// EVT-01: event IDs are unique.
func TestEVT_01_UniqueEventIDs(t *testing.T) {
	g := NewGenerator(3, 0.05)
	seen := map[string]bool{}
	for i := 0; i < 10000; i++ {
		id := g.Next().EventID
		if seen[id] {
			t.Fatalf("duplicate event_id %s", id)
		}
		seen[id] = true
	}
}
