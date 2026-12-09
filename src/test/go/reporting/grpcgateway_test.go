// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestShutdownDrainsActiveHTTP2Request(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdown, stop := context.WithCancel(ctx)
	defer stop()

	// Use httptest's trusted TLS cert for a server we control.
	fixture := httptest.NewUnstartedServer(nil)
	fixture.EnableHTTP2 = true
	fixture.StartTLS()
	client, tlsConfig := fixture.Client(), fixture.TLS.Clone()
	fixture.Close()

	entered := make(chan struct{})
	finish := make(chan struct{})
	server := &http.Server{
		TLSConfig: tlsConfig,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor != 2 {
				http.Error(w, "HTTP/2 required", http.StatusHTTPVersionNotSupported)
				return
			}
			close(entered)
			select {
			case <-finish:
				w.WriteHeader(http.StatusCreated)
				fmt.Fprint(w, "report created")
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		}),
	}
	defer server.Close()
	draining := make(chan struct{})
	server.RegisterOnShutdown(func() { close(draining) })

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- serveUntilShutdown(shutdown, server, func() error {
			return server.ServeTLS(listener, "", "")
		})
	}()

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+listener.Addr().String()+"/reports", nil)
	if err != nil {
		t.Fatal(err)
	}
	responseErr := make(chan error, 1)
	go func() {
		response, err := client.Do(request)
		if err == nil {
			defer response.Body.Close()
			var body []byte
			body, err = io.ReadAll(response.Body)
			if err == nil && (response.StatusCode != http.StatusCreated || string(body) != "report created") {
				err = fmt.Errorf("report creation returned %v, %q", response.Status, body)
			}
		}
		responseErr <- err
	}()

	select {
	case <-entered:
	case err := <-responseErr:
		t.Fatalf("request ended before reaching the handler: %v", err)
	case <-ctx.Done():
		t.Fatal("request did not reach the handler")
	}
	stop()
	select {
	case <-draining:
	case <-ctx.Done():
		t.Fatal("server did not start draining")
	}
	select {
	case err := <-serveErr:
		t.Fatalf("server exited while the handler was still running: %v", err)
	default:
	}
	close(finish)
	if err := <-responseErr; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("server did not exit after the request finished")
	}
}
