package main

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

func captureSchemaOutput(test *testing.T, command string) []byte {
	test.Helper()
	original := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		test.Fatal(err)
	}
	os.Stdout = writer
	err = emitSchema(command)
	writer.Close()
	os.Stdout = original
	if err != nil {
		reader.Close()
		test.Fatal(err)
	}
	var output bytes.Buffer
	if _, err := output.ReadFrom(reader); err != nil {
		reader.Close()
		test.Fatal(err)
	}
	reader.Close()
	return output.Bytes()
}

func TestMacroSchemaAndHelp(t *testing.T) {
	var schema struct {
		Commands []struct {
			Command  string   `json:"command"`
			ReadOnly bool     `json:"readOnly"`
			Examples []string `json:"examples"`
		} `json:"commands"`
	}
	if err := json.Unmarshal(captureSchemaOutput(t, "macro"), &schema); err != nil {
		t.Fatal(err)
	}
	if len(schema.Commands) != 1 || schema.Commands[0].Command != "macro" ||
		!schema.Commands[0].ReadOnly || len(schema.Commands[0].Examples) != 1 {
		t.Fatalf("macro schema = %#v", schema.Commands)
	}
	if output := captureSchemaOutput(t, "macro"); !bytes.Contains(output, []byte(`"command":"macro"`)) {
		t.Fatalf("macro help = %s", output)
	}
}

func TestMacroIsInGlobalSchema(t *testing.T) {
	output := captureSchemaOutput(t, "")
	if !bytes.Contains(output, []byte(`"command":"macro"`)) {
		t.Fatalf("global schema lacks macro: %s", output)
	}
}
