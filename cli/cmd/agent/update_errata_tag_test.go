package main

import "testing"

func TestNormalizeMaintenanceErrataTag(t *testing.T) {
	for _, tc := range []struct {
		input, want string
		ok          bool
	}{
		{"7.7.6.1", "v7.7.6.1", true}, {"v7.7.6.1", "v7.7.6.1", true},
		{"v7.7.6", "v7.7.6", true}, {"v7.7.6.1.2", "", false},
		{"v7.7.6.1-rc1", "", false}, {"release/7.7", "", false},
	} {
		got, ok := normalizeSemverTagRef(tc.input)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("normalize %q = (%q,%v), want (%q,%v)", tc.input, got, ok, tc.want, tc.ok)
		}
	}
}
