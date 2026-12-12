package main

import (
	"fmt"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func call(id int, input Input) porcupine.Event {
	return porcupine.Event{ClientId: id, Kind: porcupine.CallEvent, Id: id, Value: input}
}

func result(id int, output Output) porcupine.Event {
	return porcupine.Event{ClientId: id, Kind: porcupine.ReturnEvent, Id: id, Value: output}
}

func TestKeyValueModelAcceptsSequentialHistory(t *testing.T) {
	events := []porcupine.Event{
		call(0, Input{Operation: "put", Key: "key", Value: ""}),
		result(0, Output{OK: true}),
		call(1, Input{Operation: "get", Key: "key"}),
		result(1, Output{Found: true, Value: ""}),
		call(2, Input{Operation: "delete", Key: "key"}),
		result(2, Output{OK: true}),
		call(3, Input{Operation: "get", Key: "key"}),
		result(3, Output{}),
	}
	if actual := porcupine.CheckEventsTimeout(keyValueModel(), events, time.Second); actual != porcupine.Ok {
		t.Fatalf("valid history rejected: %s", actual)
	}
}

func TestAppendOnce(t *testing.T) {
	for value, expected := range map[string]porcupine.CheckResult{"ab": porcupine.Ok, "abb": porcupine.Illegal, "b": porcupine.Illegal} {
		events := []porcupine.Event{
			call(0, Input{Operation: "append", Value: "a"}), result(0, Output{OK: true}),
			call(1, Input{Operation: "append", Value: "b"}), result(1, Output{OK: true}),
			call(2, Input{Operation: "get"}), result(2, Output{Found: true, Value: value}),
		}
		if actual := porcupine.CheckOperationsTimeout(keyValueModel(), mustOperations(t, events), time.Second); actual != expected {
			t.Fatalf("read %q: %s, expected %s", value, actual, expected)
		}
	}
}

func TestKeyValueModelRejectsStaleRead(t *testing.T) {
	events := []porcupine.Event{
		call(0, Input{Operation: "put", Key: "key", Value: "new"}),
		result(0, Output{OK: true}),
		call(1, Input{Operation: "get", Key: "key"}),
		result(1, Output{Found: true, Value: "old"}),
	}
	if actual := porcupine.CheckEventsTimeout(keyValueModel(), events, time.Second); actual != porcupine.Illegal {
		t.Fatalf("stale read accepted: %s", actual)
	}
}

func TestOverlappingReadMayReturnPreviousValue(t *testing.T) {
	events := []porcupine.Event{
		call(0, Input{Operation: "put", Key: "key", Value: "new"}),
		call(1, Input{Operation: "get", Key: "key"}),
		result(0, Output{OK: true}),
		result(1, Output{}),
	}
	if actual := porcupine.CheckOperationsTimeout(keyValueModel(), mustOperations(t, events), time.Second); actual != porcupine.Ok {
		t.Fatalf("overlapping read was serialized too strictly: %s", actual)
	}
}

func TestUnknownWriteMayOrMayNotTakeEffect(t *testing.T) {
	for _, test := range []struct {
		name     string
		input    Input
		expected Output
	}{
		{name: "put visible", input: Input{Operation: "put", Key: "key", Value: "new"}, expected: Output{Found: true, Value: "new"}},
		{name: "put absent", input: Input{Operation: "put", Key: "key", Value: "new"}, expected: Output{}},
		{name: "delete absent", input: Input{Operation: "delete", Key: "key"}, expected: Output{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			events := []porcupine.Event{
				call(0, test.input),
				call(1, Input{Operation: "get", Key: "key"}),
				result(1, test.expected),
				result(0, Output{Unknown: true}),
			}
			if actual := porcupine.CheckOperationsTimeout(keyValueModel(), mustOperations(t, events), time.Second); actual != porcupine.Ok {
				t.Fatalf("valid unknown outcome rejected: %s", actual)
			}
		})
	}
}

func TestUnknownWriteCannotJustifyArbitraryValue(t *testing.T) {
	events := []porcupine.Event{
		call(0, Input{Operation: "put", Key: "key", Value: "new"}),
		call(1, Input{Operation: "get", Key: "key"}),
		result(1, Output{Found: true, Value: "other"}),
		result(0, Output{Unknown: true}),
	}
	if actual := porcupine.CheckOperationsTimeout(keyValueModel(), mustOperations(t, events), time.Second); actual != porcupine.Illegal {
		t.Fatalf("impossible value accepted: %s", actual)
	}
}

func TestHistoryValidationRejectsUnmatchedAndMismatchedEvents(t *testing.T) {
	for _, test := range []struct {
		name   string
		events []porcupine.Event
	}{
		{name: "unmatched call", events: []porcupine.Event{call(0, Input{Operation: "get", Key: "key"})}},
		{name: "unmatched return", events: []porcupine.Event{result(0, Output{})}},
		{name: "duplicate call", events: []porcupine.Event{
			call(0, Input{Operation: "get", Key: "key"}),
			call(0, Input{Operation: "get", Key: "key"}),
			result(0, Output{}),
		}},
		{name: "duplicate completed call", events: []porcupine.Event{
			call(0, Input{Operation: "get", Key: "key"}),
			result(0, Output{}),
			call(0, Input{Operation: "get", Key: "key"}),
			result(0, Output{}),
		}},
		{name: "different client", events: []porcupine.Event{
			call(0, Input{Operation: "get", Key: "key"}),
			result(1, Output{}),
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := operationsFromEvents(test.events); err == nil {
				t.Fatal("invalid history accepted")
			}
		})
	}
}

func TestCheckerTimeoutIsAnError(t *testing.T) {
	model := porcupine.Model{
		Init: func() interface{} { return nil },
		Step: func(state, input, output interface{}) (bool, interface{}) {
			time.Sleep(50 * time.Millisecond)
			return true, nil
		},
	}
	events := []porcupine.Event{
		call(0, Input{Operation: "get", Key: "key"}),
		result(0, Output{}),
	}
	actual := porcupine.CheckOperationsTimeout(model, mustOperations(t, events), time.Millisecond)
	if actual != porcupine.Unknown {
		t.Fatalf("expected checker timeout, got %s", actual)
	}
	if err := resultError(actual, time.Millisecond); err == nil {
		t.Fatal("checker timeout treated as success")
	}
}

func TestHistoryJSONRoundTrip(t *testing.T) {
	encoded := []byte(`{"seed":7,"events":[{"client_id":0,"kind":"call","id":3,"value":{"operation":"put","key":"key","value":"value"}},{"client_id":0,"kind":"return","id":3,"value":{"ok":true}}]}`)
	operations, history, err := parseHistory(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if history.Seed != 7 || len(operations) != 1 || operations[0].Call != 0 || operations[0].Return != 1 {
		t.Fatal(fmt.Sprintf("unexpected decoded history: %#v %#v", history, operations))
	}
}

func mustOperations(t *testing.T, events []porcupine.Event) []porcupine.Operation {
	t.Helper()
	operations, err := operationsFromEvents(events)
	if err != nil {
		t.Fatal(err)
	}
	return operations
}
