// Copyright 2025 The Cross-Media Measurement Authors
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
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	_ "google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/grpclog"

	"github.com/world-federation-of-advertisers/cross-media-measurement/cmms/apiv2alpha/cmmspb"
	"github.com/world-federation-of-advertisers/cross-media-measurement/reporting/apiv2alpha/reportingpb"
)

// Keep this below the reporting-grpc-gateway pod termination grace period.
const drainTimeout = 2 * time.Minute

var (
	grpcTarget          = flag.String("reporting-public-api-target", "", "gRPC target for the Reporting public API server (required)")
	grpcTargetCertHost  = flag.String("reporting-public-api-cert-host", "", "hostname of the server's certificate (optional, overrides DNS)")
	tlsTrustedCertsPath = flag.String("cert-collection-file", "", "path to PEM file containing trusted TLS certificates (required)")
	tlsCertPath         = flag.String("tls-cert-file", "", "path to PEM file containing TLS server certificate (required)")
	tlsKeyPath          = flag.String("tls-key-file", "", "path to PEM file containing private key for TLS server certificate (required)")
	port                = flag.Int("port", 8443, "port number to host the gateway on")
)

func run(ctx context.Context) error {
	// Create connection object to connect to gRPC server.
	gatewayMux := runtime.NewServeMux()
	conn, err := newClient(*grpcTarget, *tlsTrustedCertsPath, *grpcTargetCertHost)
	if err != nil {
		return err
	}
	defer conn.Close()

	// TODO: Replace with connection to health check at grpcTarget.
	// Block until the connection is actually READY.
	fmt.Printf("Waiting for gRPC connection to %s...\n", *grpcTarget)
	waitCtx, waitCancel := context.WithTimeout(ctx, 30*time.Second)
	defer waitCancel()
	for {
		state := conn.GetState()
		if state == connectivity.Idle {
			conn.Connect()
		}
		if state == connectivity.Ready {
			break
		}
		if !conn.WaitForStateChange(waitCtx, state) {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("gRPC connection did not reach READY: %w", waitCtx.Err())
		}
	}
	fmt.Println("gRPC connection established.")

	// Register handlers for every service.
	for _, f := range []func(context.Context, *runtime.ServeMux, *grpc.ClientConn) error{
		reportingpb.RegisterEventGroupsHandler,
		reportingpb.RegisterReportingSetsHandler,
		reportingpb.RegisterImpressionQualificationFiltersHandler,
		reportingpb.RegisterBasicReportsHandler,
		cmmspb.RegisterDataProvidersHandler,
		cmmspb.RegisterEventGroupMetadataDescriptorsHandler,
	} {
		if err := f(context.Background(), gatewayMux, conn); err != nil {
			return err
		}
	}

	mainMux := http.NewServeMux()
	mainMux.HandleFunc("/healthz", healthzHandler)
	mainMux.Handle("/", gatewayMux)

	server := &http.Server{
		Addr:    ":" + strconv.Itoa(*port),
		Handler: mainMux,
	}
	return serveUntilShutdown(ctx, server, func() error {
		return server.ListenAndServeTLS(*tlsCertPath, *tlsKeyPath)
	})
}

func serveUntilShutdown(ctx context.Context, server *http.Server, serve func() error) error {
	serveErr := make(chan error, 1)
	go func() { serveErr <- serve() }()

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	// Keep the upstream gRPC connection open until requests have finished.
	drainCtx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()
	if err := server.Shutdown(drainCtx); err != nil {
		return fmt.Errorf("drain HTTP gateway: %w", err)
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func newClient(target string, trustedCertsPath string, certHost string) (*grpc.ClientConn, error) {
	creds, err := credentials.NewClientTLSFromFile(trustedCertsPath, certHost)
	if err != nil {
		return nil, err
	}

	return grpc.NewClient(target, grpc.WithTransportCredentials(creds))
}

// Create a local health handler
func healthzHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

func main() {
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		grpclog.Fatal(err)
	}
}
