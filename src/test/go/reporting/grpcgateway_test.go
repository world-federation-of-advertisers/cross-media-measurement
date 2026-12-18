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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/world-federation-of-advertisers/cross-media-measurement/reporting/apiv2alpha/reportingpb"
)

const (
	parent      = "measurementConsumers/test-consumer"
	reportID    = "drained-report"
	reportName  = parent + "/basicReports/" + reportID
	reportTitle = "Report completed after SIGTERM"
)

type basicReportsBackend struct {
	reportingpb.UnimplementedBasicReportsServer
	entered chan *reportingpb.CreateBasicReportRequest
	release chan struct{}
}

func (b *basicReportsBackend) CreateBasicReport(ctx context.Context, req *reportingpb.CreateBasicReportRequest) (*reportingpb.BasicReport, error) {
	select {
	case b.entered <- req:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-b.release:
		return &reportingpb.BasicReport{Name: reportName, Title: reportTitle}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestShutdownDrainsActiveHTTP2Request(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	binary, err := runfiles.Rlocation(os.Getenv("REPORTING_GATEWAY_BINARY"))
	if err != nil {
		t.Fatal(err)
	}
	cert, roots, certPath, keyPath := testTLSFiles(t)
	backendListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer backendListener.Close()
	backend := &basicReportsBackend{entered: make(chan *reportingpb.CreateBasicReportRequest), release: make(chan struct{})}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}})))
	reportingpb.RegisterBasicReportsServer(server, backend)
	go server.Serve(backendListener)
	defer server.Stop()

	// The binary takes a port rather than a listener. Reserve a loopback port
	// and release it just before starting the gateway.
	reservation, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gatewayAddr := reservation.Addr().String()
	port := reservation.Addr().(*net.TCPAddr).Port
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	gateway := exec.CommandContext(ctx, binary,
		"--reporting-public-api-target="+backendListener.Addr().String(),
		"--cert-collection-file="+certPath, "--tls-cert-file="+certPath, "--tls-key-file="+keyPath,
		fmt.Sprintf("--port=%d", port))
	var output bytes.Buffer
	gateway.Stdout, gateway.Stderr = &output, &output
	if err := gateway.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	var gatewayErr error
	go func() {
		gatewayErr = gateway.Wait()
		close(exited)
	}()
	defer func() {
		cancel()
		<-exited
		if t.Failed() {
			t.Logf("gateway exit: %v\n%s", gatewayErr, output.String())
		}
	}()

	pollGatewayListener(t, ctx, gatewayAddr, true, exited)
	transport := &http.Transport{
		TLSClientConfig:   &tls.Config{RootCAs: roots},
		ForceAttemptHTTP2: true,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://"+gatewayAddr+"/v2alpha/"+parent+"/basicReports?basic_report_id="+reportID,
		strings.NewReader("{\"title\":\"input title\"}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	response := make(chan error, 1)
	go func() { response <- verifyReportResponse(client, req) }()

	select {
	case call := <-backend.entered:
		if call.GetParent() != parent || call.GetBasicReportId() != reportID || call.GetBasicReport().GetTitle() != "input title" {
			t.Fatalf("unexpected CreateBasicReport request: %v", call)
		}
	case err := <-response:
		t.Fatalf("request ended before reaching the gRPC backend: %v", err)
	case <-exited:
		t.Fatal("gateway exited before receiving the request")
	case <-ctx.Done():
		t.Fatal("request did not reach the gRPC backend")
	}

	if err := gateway.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	// A fresh connection must be refused before the backend is released, so
	// the request is still in flight when the binary actually begins shutdown.
	pollGatewayListener(t, ctx, gatewayAddr, false, exited)
	select {
	case err := <-response:
		t.Fatalf("request ended before the backend was released: %v", err)
	case <-exited:
		t.Fatal("gateway exited before the response was released")
	default:
	}
	close(backend.release)

	select {
	case err := <-response:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("client did not receive the complete report")
	}
	select {
	case <-exited:
		if gatewayErr != nil {
			t.Fatalf("gateway failed to shut down cleanly: %v", gatewayErr)
		}
	case <-ctx.Done():
		t.Fatal("gateway did not exit after draining")
	}
}

func pollGatewayListener(t *testing.T, ctx context.Context, addr string, wantOpen bool, exited <-chan struct{}) {
	t.Helper()
	dialer := &net.Dialer{Timeout: 100 * time.Millisecond}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err == nil {
			conn.Close()
		}
		closed := errors.Is(err, syscall.ECONNREFUSED)
		if (wantOpen && err == nil) || (!wantOpen && closed) {
			return
		}
		select {
		case <-exited:
			t.Fatalf("gateway exited while waiting for the listener (want open: %t)", wantOpen)
		case <-ctx.Done():
			t.Fatalf("gateway listener did not reach the expected state (want open: %t): %v", wantOpen, ctx.Err())
		case <-tick.C:
		}
	}
}

func verifyReportResponse(client *http.Client, req *http.Request) error {
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusOK {
		return fmt.Errorf("want HTTP/2 200; got %s %s: %s", resp.Proto, resp.Status, body)
	}
	var report struct{ Name, Title string }
	if err := json.Unmarshal(body, &report); err != nil {
		return err
	}
	if report.Name != reportName || report.Title != reportTitle {
		return fmt.Errorf("unexpected report response: %q", body)
	}
	return nil
}

func testTLSFiles(t *testing.T) (tls.Certificate, *x509.CertPool, string, string) {
	t.Helper()
	fixture := httptest.NewTLSServer(nil)
	cert := fixture.TLS.Certificates[0]
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	fixture.Close()
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, blockType string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	return cert, roots, write("cert.pem", "CERTIFICATE", cert.Certificate[0]), write("key.pem", "PRIVATE KEY", key)
}
