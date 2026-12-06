// Copyright (c) Roman Atachiants and contributors. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package http

import (
	"context"
	stdhttp "net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestZeroValueClient(t *testing.T) {
	const body = "loader test"
	modified := time.Date(2026, time.December, 6, 0, 0, 0, 0, time.UTC)
	server := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		switch r.Method {
		case stdhttp.MethodHead:
			if r.Header.Get("If-Modified-Since") == modified.Format(stdhttp.TimeFormat) {
				w.WriteHeader(stdhttp.StatusNotModified)
				return
			}
			w.Header().Set("Last-Modified", modified.Format(stdhttp.TimeFormat))
		case stdhttp.MethodGet:
			_, _ = w.Write([]byte(body))
		default:
			w.WriteHeader(stdhttp.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	var client Client
	if got, err := client.Download(server.URL); err != nil || string(got) != body {
		t.Fatalf("Download() = %q, %v; want %q, nil", got, err, body)
	}
	if got, err := client.DownloadIf(t.Context(), server.URL, modified); err != nil || got != nil {
		t.Fatalf("DownloadIf() on unchanged data = %q, %v; want nil, nil", got, err)
	}
	if got, err := client.DownloadIf(t.Context(), server.URL, modified.Add(-time.Second)); err != nil || string(got) != body {
		t.Fatalf("DownloadIf() on updated data = %q, %v; want %q, nil", got, err, body)
	}
}
