package main

import "testing"

func TestTopicMatches(t *testing.T) {
	tests := []struct {
		name string
		sub  string
		pub  string
		want bool
	}{
		{"exact", "sensors/a/temp", "sensors/a/temp", true},
		{"single level wildcard", "sensors/+/temp", "sensors/a/temp", true},
		{"wildcard wrong tail", "sensors/+/temp", "sensors/a/humidity", false},
		{"plus does not span levels", "sensors/+", "sensors/a/temp", false},
		{"hash matches everything", "#", "any/topic/at/all", true},
		{"trailing hash", "sensors/#", "sensors/a/temp", true},
		{"trailing hash wrong prefix", "sensors/#", "other/a/temp", false},
		{"depth mismatch shorter published", "a/b/c", "a/b", false},
		{"depth mismatch longer published", "a/b", "a/b/c", false},
		{"segment mismatch", "a/b/c", "a/x/c", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := topicMatches(tc.sub, tc.pub); got != tc.want {
				t.Errorf("topicMatches(%q, %q) = %v, want %v", tc.sub, tc.pub, got, tc.want)
			}
		})
	}
}
