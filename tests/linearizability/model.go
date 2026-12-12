package main

import (
	"sort"

	"github.com/anishathalye/porcupine"
)

type Input struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value,omitempty"`
}

type Output struct {
	OK      bool   `json:"ok,omitempty"`
	Found   bool   `json:"found,omitempty"`
	Value   string `json:"value,omitempty"`
	Unknown bool   `json:"unknown,omitempty"`
}

type kvState struct {
	Found bool
	Value string
}

func keyValueModel() porcupine.Model {
	model := porcupine.NondeterministicModel{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			partitions := make(map[string][]porcupine.Operation)
			for _, operation := range history {
				input := operation.Input.(Input)
				partitions[input.Key] = append(partitions[input.Key], operation)
			}
			keys := make([]string, 0, len(partitions))
			for key := range partitions {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			result := make([][]porcupine.Operation, 0, len(keys))
			for _, key := range keys {
				result = append(result, partitions[key])
			}
			return result
		},
		Init: func() []interface{} {
			return []interface{}{kvState{}}
		},
		Step: func(state, input, output interface{}) []interface{} {
			current := state.(kvState)
			request := input.(Input)
			response := output.(Output)
			if request.Operation == "get" {
				if response.Unknown || (response.Found == current.Found &&
					(!response.Found || response.Value == current.Value)) {
					return []interface{}{current}
				}
				return nil
			}
			if response.Unknown {
				return []interface{}{current, applyWrite(current, request)}
			}
			if !response.OK {
				return nil
			}
			return []interface{}{applyWrite(current, request)}
		},
		Equal: func(first, second interface{}) bool {
			return first.(kvState) == second.(kvState)
		},
	}
	return model.ToModel()
}

func applyWrite(state kvState, input Input) kvState {
	if input.Operation == "append" {
		return kvState{Found: true, Value: state.Value + input.Value}
	}
	if input.Operation == "delete" {
		return kvState{}
	}
	return kvState{Found: true, Value: input.Value}
}
