package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/anishathalye/porcupine"
)

func main() {
	historyPath := flag.String("history", "", "operation history JSON file")
	timeout := flag.Duration("timeout", 20*time.Second, "linearizability check timeout")
	flag.Parse()
	if *historyPath == "" {
		fmt.Fprintln(os.Stderr, "-history is required")
		os.Exit(2)
	}
	encoded, err := os.ReadFile(*historyPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	operations, history, err := parseHistory(encoded)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	result := porcupine.CheckOperationsTimeout(keyValueModel(), operations, *timeout)
	if err := resultError(result, *timeout); err != nil {
		fmt.Fprintf(os.Stderr, "seed=%d: %v; history=%s\n", history.Seed, err, *historyPath)
		if result == porcupine.Unknown {
			os.Exit(2)
		}
		os.Exit(1)
	}
	fmt.Printf("seed=%d: %d operations are linearizable\n", history.Seed, len(operations))
}
