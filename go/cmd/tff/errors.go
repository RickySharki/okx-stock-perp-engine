package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

type cliError struct {
	err         error
	code        string
	hint        string
	suggestions []string
	usage       string
}

func (e cliError) Error() string { return e.err.Error() }
func (e cliError) Unwrap() error { return e.err }

func commandError(command string, err error) error {
	if err == nil {
		return nil
	}
	var existing cliError
	if errors.As(err, &existing) {
		return err
	}
	code := "command_failed"
	message := strings.ToLower(err.Error())
	switch {
	case strings.Contains(message, "unknown command"):
		code = "unknown_command"
	case strings.Contains(message, "invalid") || strings.Contains(message, "expected") || strings.Contains(message, "usage"):
		code = "invalid_arguments"
	}
	return cliError{err: err, code: code, suggestions: suggestions(command), usage: usage(command)}
}

func emitError(err error) {
	var item cliError
	if !errors.As(err, &item) {
		item = cliError{err: err, code: "command_failed"}
	}
	payload := map[string]any{
		"ok":          false,
		"error":       item.err.Error(),
		"code":        item.code,
		"hint":        item.hint,
		"suggestions": item.suggestions,
		"usage":       item.usage,
	}
	encoder := json.NewEncoder(os.Stderr)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(payload)
}

func success(command string, value any) error {
	if value == nil {
		value = map[string]any{}
	}
	if object, ok := value.(map[string]any); ok {
		object["ok"] = true
		object["command"] = command
		return emitJSON(object)
	}
	return emitJSON(map[string]any{"ok": true, "command": command, "data": value})
}

func wrapUsage(command, message string) error {
	return cliError{err: fmt.Errorf("%s", message), code: "invalid_arguments", usage: usage(command), suggestions: suggestions(command)}
}
