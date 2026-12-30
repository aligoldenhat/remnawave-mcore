package main

import (
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestIdleConfig(t *testing.T) {
	for _, c := range []struct {
		config  string
		want    time.Duration
		invalid bool
	}{
		{"{}", 0, false},
		{"yamux-idle-timeouts: {ws: 0s}", 0, false},
		{"yamux-idle-timeouts: {ws: 30s}", 30 * time.Second, false},
		{"yamux-idle-timeouts: {ws: 10}", 0, true},
		{"yamux-idle-timeouts: {ws: 500ms}", 0, true},
		{"yamux-idle-timeouts: {other: 30s}", 0, true},
		{"yamux-idle-timeouts: null", 0, true},
	} {
		var doc map[string]any
		if err := yaml.Unmarshal([]byte(c.config), &doc); err != nil {
			t.Fatal(err)
		}
		specs := []listenerSpec{{Name: "ws"}, {Name: "xhttp"}}
		err := applyIdleTimeouts(doc, specs)
		if (err != nil) != c.invalid || specs[0].YamuxIdleTimeout != c.want || specs[1].YamuxIdleTimeout != 0 || (!c.invalid && len(doc) != 0) {
			t.Fatalf("%s: %v %+v", c.config, err, specs)
		}
	}
}
