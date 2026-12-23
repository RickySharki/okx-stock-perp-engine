package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"trade/shadow/internal/events"
)

type commandSchema struct {
	Command  string       `json:"command"`
	Actions  []string     `json:"actions,omitempty"`
	Flags    []schemaFlag `json:"flags,omitempty"`
	ReadOnly bool         `json:"readOnly"`
	Examples []string     `json:"examples,omitempty"`
}

type schemaFlag struct {
	Name     string `json:"name"`
	Alias    string `json:"alias,omitempty"`
	Type     string `json:"type"`
	Default  any    `json:"default,omitempty"`
	Required bool   `json:"required,omitempty"`
}

func eventFlags(command string) []schemaFlag {
	flags := events.Flags(command)
	var result []schemaFlag
	flags.VisitAll(func(option *flag.Flag) {
		if len(option.Name) == 1 {
			return
		}
		value := option.Value.(flag.Getter).Get()
		item := schemaFlag{Name: option.Name, Type: fmt.Sprintf("%T", value)}
		if item.Type == "int64" {
			item.Type = "int"
		}
		if option.DefValue != "" {
			item.Default = value
		}
		flags.VisitAll(func(other *flag.Flag) {
			if len(other.Name) == 1 && other.Value == option.Value {
				item.Alias = other.Name
			}
		})
		result = append(result, item)
	})
	return result
}

var schemas = []commandSchema{
	{Command: "schema", ReadOnly: true, Examples: []string{"tff schema"}},
	{Command: "patrol", ReadOnly: true, Examples: []string{"tff patrol"}},
	{Command: "daemon", ReadOnly: false, Flags: []schemaFlag{{Name: "duration", Type: "duration", Default: "0s"}, {Name: "init-only", Type: "bool", Default: false}}, Examples: []string{"tff daemon"}},
	{Command: "macro", ReadOnly: true, Examples: []string{"tff macro"}},
	{Command: "doctor", ReadOnly: true},
	{Command: "top", ReadOnly: true, Flags: []schemaFlag{{Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "depth", ReadOnly: true, Flags: []schemaFlag{{Name: "symbol", Alias: "s", Type: "string", Required: true}}},
	{Command: "intel", ReadOnly: true, Flags: []schemaFlag{{Name: "symbol", Alias: "s", Type: "string", Required: true}}},
	{Command: "market", ReadOnly: true, Flags: []schemaFlag{{Name: "symbol", Alias: "s", Type: "string", Required: true}, {Name: "bar", Alias: "b", Type: "string", Default: "15m"}, {Name: "limit", Alias: "n", Type: "int", Default: 24}}},
	{Command: "movers", ReadOnly: true, Flags: []schemaFlag{{Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "connections", ReadOnly: true, Flags: []schemaFlag{{Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "journal", ReadOnly: true, Flags: []schemaFlag{{Name: "limit", Alias: "n", Type: "int", Default: 50}}},
	{Command: "samples", ReadOnly: true, Flags: []schemaFlag{{Name: "symbol", Alias: "s", Type: "string"}, {Name: "resource", Type: "string"}, {Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "buzz", ReadOnly: true, Flags: []schemaFlag{{Name: "symbol", Alias: "s", Type: "string"}, {Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "spot", ReadOnly: true, Flags: []schemaFlag{{Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "news", ReadOnly: true, Flags: []schemaFlag{{Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "scan", ReadOnly: true, Flags: []schemaFlag{{Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "catalysts", ReadOnly: true, Flags: []schemaFlag{{Name: "symbol", Alias: "s", Type: "string"}, {Name: "limit", Alias: "n", Type: "int", Default: 20}}},
	{Command: "sync", ReadOnly: false, Flags: []schemaFlag{{Name: "symbol", Alias: "s", Type: "string", Required: true}, {Name: "bar", Alias: "b", Type: "string", Default: "all"}, {Name: "limit", Alias: "n", Type: "int", Default: 300}}},
	{Command: "events", ReadOnly: true, Flags: eventFlags("events")},
	{Command: "rule", ReadOnly: false, Flags: eventFlags("rule"), Actions: []string{"test", "list", "add", "del", "enable", "disable", "clear"}},
	{Command: "webhook", ReadOnly: false, Flags: eventFlags("webhook"), Actions: []string{"status", "list", "add", "del", "enable", "disable", "clear"}},
}

func emitSchema(command string) error {
	if command == "" || command == "help" || command == "schema" {
		return emitJSON(map[string]any{"ok": true, "schemaVersion": 1, "commands": schemas, "output": "json", "errors": "stderr_json"})
	}
	for _, item := range schemas {
		if item.Command == command {
			return emitJSON(map[string]any{"ok": true, "schemaVersion": 1, "commands": []commandSchema{item}, "output": "json", "errors": "stderr_json"})
		}
	}
	return emitJSON(map[string]any{"ok": false, "error": "unknown command", "code": "unknown_command", "suggestions": suggestions(command), "usage": "tff schema"})
}

func emitJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetEscapeHTML(false)
	return encoder.Encode(value)
}

func suggestions(input string) []string {
	type candidate struct {
		name string
		dist int
	}
	all := make([]candidate, 0, len(schemas))
	for _, item := range schemas {
		distance := editDistance(strings.ToLower(input), item.Command)
		if distance <= max(2, len(input)/2) {
			all = append(all, candidate{item.Command, distance})
		}
	}
	slices.SortFunc(all, func(left, right candidate) int {
		if left.dist != right.dist {
			return left.dist - right.dist
		}
		return strings.Compare(left.name, right.name)
	})
	result := make([]string, 0, min(3, len(all)))
	for _, item := range all[:min(3, len(all))] {
		result = append(result, item.name)
	}
	return result
}

func editDistance(left, right string) int {
	previous := make([]int, len(right)+1)
	for index := range previous {
		previous[index] = index
	}
	for row, leftChar := range left {
		current := make([]int, len(right)+1)
		current[0] = row + 1
		for column, rightChar := range right {
			cost := 0
			if leftChar != rightChar {
				cost = 1
			}
			current[column+1] = min(current[column]+1, previous[column+1]+1, previous[column]+cost)
		}
		previous = current
	}
	return previous[len(right)]
}

func usage(command string) string {
	for _, item := range schemas {
		if item.Command == command {
			return fmt.Sprintf("tff %s --help", command)
		}
	}
	return "tff schema"
}
