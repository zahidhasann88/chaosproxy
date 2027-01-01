package config

import (
	"strings"
	"testing"
)

func TestExampleConfigLoads(t *testing.T) {
	c, err := Load("../../config.example.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Routes) != 2 || c.Routes[0].Upstream != "127.0.0.1:5432" {
		t.Fatalf("unexpected config: %+v", c)
	}
}

func TestParseRejects(t *testing.T) {
	tests := map[string]struct{ in, wantErr string }{
		"no routes":     {`{}`, "no routes"},
		"unknown field": {`{"routs": []}`, "unknown field"},
		"trailing data": {`{"routes":[{"name":"a","listen":":0","upstream":"h:1"}]} x`, "after the config"},
		"missing name":  {`{"routes":[{"listen":":0","upstream":"h:1"}]}`, "name is required"},
		"bad listen":    {`{"routes":[{"name":"a","listen":"80","upstream":"h:1"}]}`, "listen"},
		"bad upstream":  {`{"routes":[{"name":"a","listen":":0","upstream":"h"}]}`, "upstream"},
		"no port":       {`{"routes":[{"name":"a","listen":":0","upstream":"h:"}]}`, "port is required"},
		"bad fault": {`{"routes":[{"name":"a","listen":":0","upstream":"h:1",
			"faults":[{"name":"f","type":"reset"}]}]}`, `route "a": fault "f": direction`},
		"duplicate fault": {`{"routes":[{"name":"a","listen":":0","upstream":"h:1",
			"faults":[{"name":"f","type":"reset","direction":"both"},
			{"name":"f","type":"reset","direction":"both"}]}]}`, "duplicate fault name"},
		"duplicate": {`{"routes":[{"name":"a","listen":":0","upstream":"h:1"},
			{"name":"a","listen":":0","upstream":"h:1"}]}`, "duplicate"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(strings.NewReader(tt.in))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got error %v, want one containing %q", err, tt.wantErr)
			}
		})
	}
}
