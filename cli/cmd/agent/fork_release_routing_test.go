// AI-NOTICE:Schema-Version=0.1
// AI-NOTICE:License=AGPL-3.0-or-later
// AI-NOTICE:Project=Ava
// AI-NOTICE:Repository=https://github.com/pi0n00r/Ava

package main

import (
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
)

type releaseRoundTrip func(*http.Request) (*http.Response, error)

func (f releaseRoundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestForkSelfUpdateHintUsesMaintainedRelease(t *testing.T) {
	oldVersion, oldTransport, oldStdout := version, http.DefaultTransport, os.Stdout
	t.Cleanup(func() {
		version, http.DefaultTransport, os.Stdout = oldVersion, oldTransport, oldStdout
	})
	version = "v7.8.5"
	http.DefaultTransport = releaseRoundTrip(func(request *http.Request) (*http.Response, error) {
		if got, want := request.URL.String(), "https://api.github.com/repos/pi0n00r/Ava/releases/latest"; got != want {
			t.Errorf("release lookup = %s, want %s", got, want)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"tag_name":"v7.8.6"}`)),
			Request:    request,
		}, nil
	})
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = write
	printSelfUpdateHint()
	write.Close()
	output, err := io.ReadAll(read)
	read.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(output), "https://raw.githubusercontent.com/pi0n00r/Ava/main/scripts/install-cli.sh") {
		t.Fatalf("self-update hint did not use maintained installer: %s", output)
	}
}
