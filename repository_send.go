package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
)

// Keep message data off the command line. Interpolating JSON into a second
// command can consume backslashes, particularly in quotes inside strings.
func repositoryRecord(body []byte, group string) ([]byte, error) {
	if !json.Valid(body) {
		return nil, errors.New("queue send requires one JSON value on stdin")
	}
	return json.Marshal(struct {
		Body     json.RawMessage `json:"body"`
		Group    string          `json:"group"`
		Attempts int             `json:"attempts"`
	}{body, group, 0})
}

func sendRepository(args []string) error {
	body, err := io.ReadAll(os.Stdin)
	if err != nil {
		return err
	}
	record, err := repositoryRecord(body, getArg(args, 1, ""))
	if err != nil {
		return err
	}
	cmd := exec.Command("aux4", "repository", "write", safeTableName(getArg(args, 0, "")), "--db", getArg(args, 2, ".queue.db"))
	cmd.Stdin = bytes.NewReader(record)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
