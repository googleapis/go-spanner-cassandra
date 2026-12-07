/*
Copyright 2024 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

/*
This file provides a simple launcher for the Cassandra-to-Spanner proxy.
The launcher starts the proxy, allowing CQL clients (like cqlsh) to connect
to it as if it were a Cassandra database. Once started, the proxy listens for connections (default
localhost:9042) and remains active until a SIGINT or SIGTERM signal is received,
at which point it shuts down gracefully.
*/

package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	spanner "github.com/googleapis/go-spanner-cassandra/cassandra/gocql"
	"github.com/googleapis/go-spanner-cassandra/logger"
	"go.uber.org/zap"
	"google.golang.org/api/option"
)

func main() {
	databaseURI := flag.String(
		"db",
		"",
		"The Spanner database URI (required)",
	)

	tcpEndpoint := flag.String(
		"tcp",
		":9042",
		"The Spanner Adapter proxy listner address. Default to :9042 to bind all network interfaces due to docker forwarding",
	)

	numGrpcChannels := flag.Int(
		"grpc-channels",
		4,
		"The number of channels when dial grpc connection. Default to 4.",
	)

	logLevel := flag.String(
		"log",
		"info",
		"Log level. Default to info.",
	)

	maxCommitDelay := flag.Int(
		"max_commit_delay",
		0,
		"The maximum delay in milliseconds. Default is 0 (disabled).",
	)
	spannerEndpoint := flag.String(
		"endpoint",
		"",
		"The Spanner service endpoint (optional). Defaults to spanner.<universe_domain>:443 (spanner.googleapis.com:443 in the default universe).",
	)

	universeDomain := flag.String(
		"universe-domain",
		"",
		"The Cloud universe domain (optional). Falls back to GOOGLE_CLOUD_UNIVERSE_DOMAIN and then googleapis.com.",
	)

	usePlainText := flag.Bool(
		"usePlainText",
		false,
		"Whether to use plain-text connection to Spanner. Default to false.",
	)

	experimentalHost := flag.Bool(
		"experimentalHost",
		false,
		"Spanner Endpoint is an experimental host instance (optional). Default to false. Deprecated: Use --instanceType=OMNI with --endpoint instead.",
	)

	instanceType := flag.String(
		"instanceType",
		"CLOUD",
		"Specifies the type of Spanner instance to connect to (CLOUD or OMNI). Defaults to CLOUD.",
	)

	caCertificate := flag.String(
		"caCertificate",
		"",
		"The CA certificate file path for establishing tls connection(optional). Default to empty.",
	)

	clientCertificate := flag.String(
		"clientCertificate",
		"",
		"The client certificate file path for establishing mTLS connection(optional). Default to empty.",
	)

	clientKey := flag.String(
		"clientKey",
		"",
		"The client key file path for establishing mTLS connection(optional). Default to empty.",
	)

	proxyTLSCertFile := flag.String(
		"proxyTLSCertFile",
		"",
		"The server certificate file path for proxy TLS connection(optional). Default to empty.",
	)

	proxyTLSKeyFile := flag.String(
		"proxyTLSKeyFile",
		"",
		"The server key file path for proxy TLS connection(optional). Default to empty.",
	)

	flag.Parse()

	if *databaseURI == "" {
		fmt.Println("Error: --db is required")
		flag.Usage()
		os.Exit(1)
	}

	if *experimentalHost {
		logger.Warn("Flag --experimentalHost is deprecated, use --instanceType=OMNI with --endpoint instead.")
	}

	opts := &spanner.Options{
		DatabaseUri:       *databaseURI,
		TCPEndpoint:       *tcpEndpoint,
		NumGrpcChannels:   *numGrpcChannels,
		LogLevel:          *logLevel,
		MaxCommitDelay:    *maxCommitDelay,
		SpannerEndpoint:   *spannerEndpoint,
		UsePlainText:      *usePlainText,
		ExperimentalHost:  *experimentalHost,
		InstanceType:      spanner.InstanceType(strings.ToUpper(*instanceType)),
		CaCertificate:     *caCertificate,
		ClientCertificate: *clientCertificate,
		ClientKey:         *clientKey,
		ProxyTLSCertFile:  *proxyTLSCertFile,
		ProxyTLSKeyFile:   *proxyTLSKeyFile,
	}
	if *universeDomain != "" {
		opts.GoogleApiOpts = append(opts.GoogleApiOpts, option.WithUniverseDomain(*universeDomain))
	}

	cluster := spanner.NewCluster(opts)
	if cluster == nil {
		logger.Error("Failed to initialize Spanner Cassandra Adapter")
	}
	defer spanner.CloseCluster(cluster)

	logger.Info(
		"Spanner Cassandra Adapter created successfully",
		zap.String("connected database", *databaseURI),
	)

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	<-sigchan

	logger.Info("Shutting down Spanner Cassandra Adapter...")
}
