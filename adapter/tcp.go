/*
Copyright 2025 Google LLC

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

package adapter

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/datastax/go-cassandra-native-protocol/frame"
	"github.com/googleapis/go-spanner-cassandra/logger"

	"go.uber.org/zap"
)

// TCPProxy encapsulates a Spanner Adapter proxy.
type TCPProxy struct {
	opts             Options
	listener         net.Listener
	client           *AdapterClient
	nextConnectionID int
	globalState      *globalState
	acceptDone       chan struct{}
}

// NewTCPProxy returns a new Spanner Adapter proxy.
func NewTCPProxy(opts Options) (*TCPProxy, error) {
	ctx := context.Background()
	if opts.Protocol == nil {
		return nil, fmt.Errorf("nil protocol adapter provided to spanner TCPProxy")
	}
	if opts.NumGrpcChannels <= 0 {
		opts.NumGrpcChannels = 4
	}
	if opts.ExperimentalHost {
		opts.InstanceType = Omni
	}
	if opts.InstanceType == Omni && !strings.Contains(opts.DatabaseUri, "/") {
		opts.DatabaseUri = "projects/default/instances/default/databases/" + opts.DatabaseUri
	}

	// Create spanner adapter client.
	cl, err := newAdapterClient(ctx, opts)
	if err != nil {
		return nil, err
	}

	// Create initial session
	err = cl.createSession(ctx, opts)
	if err != nil {
		return nil, err
	}

	// Get or create global state cache.
	globalState, err := NewDefaultGlobalState(maxGlobalStateSize)
	if err != nil {
		return nil, err
	}

	// Create TCP proxy.
	proxy := &TCPProxy{
		opts:        opts,
		client:      cl,
		globalState: globalState,
	}

	// Start local listener.
	if opts.TCPEndpoint == "" {
		opts.TCPEndpoint = "localhost:9042"
	}
	if (opts.ProxyTLSCertFile != "") != (opts.ProxyTLSKeyFile != "") {
		return nil, fmt.Errorf("both ProxyTLSCertFile and ProxyTLSKeyFile must be specified for TLS support")
	}
	if opts.ProxyTLSCertFile != "" && opts.ProxyTLSKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(opts.ProxyTLSCertFile, opts.ProxyTLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load proxy TLS key pair: %w", err)
		}
		tlsConfig := &tls.Config{Certificates: []tls.Certificate{cert}}
		proxy.listener, err = tls.Listen("tcp", opts.TCPEndpoint, tlsConfig)
	} else {
		proxy.listener, err = net.Listen("tcp", opts.TCPEndpoint)
	}
	if err != nil {
		return nil, fmt.Errorf(
			"spanner proxy failed to listen on local port: %w",
			err,
		)
	}
	logger.Info(
		"Spanner proxy listening on ",
		zap.String("tcp_port", proxy.listener.Addr().String()),
	)

	// Start accept loop.
	proxy.acceptDone = make(chan struct{})
	go func() {
		defer close(proxy.acceptDone)
		for {
			// Wait for a connection.
			conn, err := proxy.listener.Accept()

			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					break
				} else {
					logger.Error("Spanner proxy failed to accept connection", zap.Error(err))
					break
				}
			}
			logger.Debug(
				"Spanner proxy received a connection, assigning ID",
				zap.Int("connection_id", proxy.nextConnectionID),
			) // Prepare to accept next connection.

			dc := &driverConnection{
				connectionID:  proxy.nextConnectionID,
				protocol:      opts.Protocol,
				adapterClient: proxy.client,
				executor: &requestExecutor{
					protocol:    opts.Protocol,
					client:      proxy.client,
					globalState: proxy.globalState,
					opts:        &proxy.opts,
				},
				driverConn:  conn,
				globalState: proxy.globalState,
				md:          cl.md,
				codec:       frame.NewCodec(),
				rawCodec:    frame.NewRawCodec(),
			}

			go dc.handleConnection(ctx)
			proxy.nextConnectionID++
		}

		logger.Debug("Spanner proxy accept loop exited")
	}()

	return proxy, nil
}

// Addr returns the address of the proxy.
func (proxy *TCPProxy) Addr() net.Addr {
	return proxy.listener.Addr()
}

// Close closes the proxy listener and waits for the accept loop to exit.
func (proxy *TCPProxy) Close() {
	proxy.listener.Close()
	<-proxy.acceptDone
}
