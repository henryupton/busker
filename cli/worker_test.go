package cli

import "testing"

func TestRelease(t *testing.T) {
	for version, want := range map[string]string{
		"v0.3.0": "0.3.0", "v1.0.0-rc.1": "1.0.0-rc.1", "(devel)": "", "": "", "v0.3.0+dirty": "",
		"v0.3.1-0.20261224093000-0123456789ab": "", "v0.0.0-20261224093000-0123456789ab": "",
	} {
		if got := release(version); got != want {
			t.Errorf("%s: got %q, want %q", version, got, want)
		}
	}
}
