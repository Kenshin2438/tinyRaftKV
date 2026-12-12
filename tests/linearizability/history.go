package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/anishathalye/porcupine"
)

type Event struct {
	ClientID int             `json:"client_id"`
	Kind     string          `json:"kind"`
	ID       int             `json:"id"`
	Value    json.RawMessage `json:"value"`
}

type History struct {
	Seed   uint64  `json:"seed"`
	Events []Event `json:"events"`
}

type pendingCall struct {
	clientID int
	index    int
	input    Input
}

func parseHistory(encoded []byte) ([]porcupine.Operation, History, error) {
	var history History
	if err := decodeStrict(encoded, &history); err != nil {
		return nil, History{}, fmt.Errorf("decode history: %w", err)
	}
	events := make([]porcupine.Event, 0, len(history.Events))
	for _, event := range history.Events {
		if event.ClientID < 0 || event.ID < 0 {
			return nil, History{}, fmt.Errorf("event %d has a negative client or operation ID", event.ID)
		}
		kind := porcupine.CallEvent
		switch event.Kind {
		case "call":
			var input Input
			if err := decodeStrict(event.Value, &input); err != nil {
				return nil, History{}, fmt.Errorf("decode call %d: %w", event.ID, err)
			}
			if err := validateInput(input); err != nil {
				return nil, History{}, fmt.Errorf("call %d: %w", event.ID, err)
			}
			events = append(events, porcupine.Event{ClientId: event.ClientID, Kind: kind, Id: event.ID, Value: input})
		case "return":
			var output Output
			if err := decodeStrict(event.Value, &output); err != nil {
				return nil, History{}, fmt.Errorf("decode return %d: %w", event.ID, err)
			}
			kind = porcupine.ReturnEvent
			events = append(events, porcupine.Event{ClientId: event.ClientID, Kind: kind, Id: event.ID, Value: output})
		default:
			return nil, History{}, fmt.Errorf("event %d has invalid kind %q", event.ID, event.Kind)
		}
	}
	operations, err := operationsFromEvents(events)
	if err != nil {
		return nil, History{}, err
	}
	return operations, history, nil
}

func operationsFromEvents(events []porcupine.Event) ([]porcupine.Operation, error) {
	calls := make(map[int]pendingCall)
	seenCalls := make(map[int]struct{})
	operations := make([]porcupine.Operation, 0, len(events)/2)
	for index, event := range events {
		if event.Kind == porcupine.CallEvent {
			if event.ClientId < 0 || event.Id < 0 {
				return nil, fmt.Errorf("event %d has a negative client or operation ID", event.Id)
			}
			input, ok := event.Value.(Input)
			if !ok {
				return nil, fmt.Errorf("call %d has an invalid input", event.Id)
			}
			if err := validateInput(input); err != nil {
				return nil, fmt.Errorf("call %d: %w", event.Id, err)
			}
			if _, exists := seenCalls[event.Id]; exists {
				return nil, fmt.Errorf("call %d is duplicated", event.Id)
			}
			seenCalls[event.Id] = struct{}{}
			calls[event.Id] = pendingCall{clientID: event.ClientId, index: index, input: input}
			continue
		}
		call, exists := calls[event.Id]
		if !exists {
			return nil, fmt.Errorf("return %d has no preceding call", event.Id)
		}
		if call.clientID != event.ClientId {
			return nil, fmt.Errorf("return %d has a different client", event.Id)
		}
		output, ok := event.Value.(Output)
		if !ok {
			return nil, fmt.Errorf("return %d has an invalid output", event.Id)
		}
		if err := validateOutput(call.input, output); err != nil {
			return nil, fmt.Errorf("return %d: %w", event.Id, err)
		}
		operations = append(operations, porcupine.Operation{
			ClientId: call.clientID,
			Input:    call.input,
			Call:     int64(call.index),
			Output:   output,
			Return:   int64(index),
		})
		delete(calls, event.Id)
	}
	if len(calls) != 0 {
		return nil, fmt.Errorf("%d calls have no return", len(calls))
	}
	return operations, nil
}

func validateInput(input Input) error {
	switch input.Operation {
	case "put", "append":
		return nil
	case "get", "delete":
		if input.Value != "" {
			return fmt.Errorf("%s has a value", input.Operation)
		}
		return nil
	default:
		return fmt.Errorf("unknown operation %q", input.Operation)
	}
}

func validateOutput(input Input, output Output) error {
	if output.Unknown {
		if output.OK || output.Found || output.Value != "" {
			return fmt.Errorf("unknown outcome has a determined result")
		}
		return nil
	}
	if input.Operation == "get" {
		if output.OK || (!output.Found && output.Value != "") {
			return fmt.Errorf("invalid read result")
		}
		return nil
	}
	if !output.OK || output.Found || output.Value != "" {
		return fmt.Errorf("invalid acknowledged write result")
	}
	return nil
}

func decodeStrict(encoded []byte, target interface{}) error {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(interface{})); err != io.EOF {
		return fmt.Errorf("unexpected content after JSON value")
	}
	return nil
}

func resultError(result porcupine.CheckResult, timeout time.Duration) error {
	switch result {
	case porcupine.Ok:
		return nil
	case porcupine.Illegal:
		return fmt.Errorf("history is not linearizable")
	default:
		return fmt.Errorf("linearizability check timed out after %s", timeout)
	}
}
