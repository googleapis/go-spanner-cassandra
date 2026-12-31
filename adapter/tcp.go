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
	"sync"
	"time"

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

	cancel    context.CancelFunc
	closeOnce sync.Once
	mu        sync.Mutex
	closed    bool
	conns     map[net.Conn]struct{}
	wg        sync.WaitGroup
}

// NewTCPProxy returns a new Spanner Adapter proxy.
func NewTCPProxy(opts Options) (proxy *TCPProxy, retErr error) {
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
	if (opts.ProxyTLSCertFile != "") != (opts.ProxyTLSKeyFile != "") {
		return nil, fmt.Errorf("both ProxyTLSCertFile and ProxyTLSKeyFile must be specified for TLS support")
	}
	var tlsConfig *tls.Config
	if opts.ProxyTLSCertFile != "" {
		cert, err := tls.LoadX509KeyPair(opts.ProxyTLSCertFile, opts.ProxyTLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load proxy TLS key pair: %w", err)
		}
		tlsConfig = &tls.Config{Certificates: []tls.Certificate{cert}}
	}

	// Create spanner adapter client.
	cl, err := newAdapterClient(ctx, opts)
	if err != nil {
		return nil, err
	}
	started := false
	defer func() {
		if started {
			return
		}
		if proxy != nil && proxy.listener != nil {
			if closeErr := proxy.listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) && retErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("failed to close proxy listener: %w", closeErr))
			}
		}
		if closeErr := cl.close(); closeErr != nil && retErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("failed to close adapter client: %w", closeErr))
		}
	}()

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
	proxy = &TCPProxy{
		opts:        opts,
		client:      cl,
		globalState: globalState,
		conns:       make(map[net.Conn]struct{}),
	}

	// Start local listener.
	if opts.TCPEndpoint == "" {
		opts.TCPEndpoint = "localhost:9042"
	}
	if tlsConfig != nil {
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

	proxyCtx, cancel := context.WithCancel(ctx)
	proxy.cancel = cancel

	// Start accept loop.
	proxy.wg.Add(1)
	go func() {
		defer proxy.wg.Done()
		for {
			// Wait for a connection.
			conn, err := proxy.listener.Accept()

			if err != nil {
				if errors.Is(err, net.ErrClosed) || proxyCtx.Err() != nil {
					break
				}
				logger.Error("Spanner proxy failed to accept connection", zap.Error(err))
				select {
				case <-proxyCtx.Done():
					return
				case <-time.After(10 * time.Millisecond):
				}
				continue
			}
			if !proxy.trackConnection(conn) {
				if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
					logger.Debug("Error closing connection accepted during proxy shutdown", zap.Error(closeErr))
				}
				break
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

			go func() {
				defer proxy.untrackConnection(conn)
				dc.handleConnection(proxyCtx)
			}()
			proxy.nextConnectionID++
		}

		logger.Debug("Spanner proxy accept loop exited")
	}()

	started = true
	return proxy, nil
}

func (proxy *TCPProxy) trackConnection(conn net.Conn) bool {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	if proxy.closed {
		return false
	}
	proxy.conns[conn] = struct{}{}
	proxy.wg.Add(1)
	return true
}

func (proxy *TCPProxy) untrackConnection(conn net.Conn) {
	proxy.mu.Lock()
	delete(proxy.conns, conn)
	proxy.mu.Unlock()
	proxy.wg.Done()
}

// Addr returns the address of the proxy.
func (proxy *TCPProxy) Addr() net.Addr {
	return proxy.listener.Addr()
}

// Close stops accepting new connections, cancels in-flight requests, closes
// active client connections, waits for proxy goroutines to exit, and closes
// the underlying Spanner adapter client.
func (proxy *TCPProxy) Close() {
	if proxy == nil {
		return
	}
	proxy.closeOnce.Do(func() {
		// Cancel in-flight Spanner RPCs and retry sleeps.
		proxy.cancel()

		// Prevent newly accepted connections from being registered, then release
		// the mutex before closing sockets.
		proxy.mu.Lock()
		proxy.closed = true
		activeConns := proxy.conns
		proxy.conns = nil
		proxy.mu.Unlock()

		if err := proxy.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			logger.Error("Error closing Spanner proxy listener", zap.Error(err))
		}
		for conn := range activeConns {
			if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				logger.Debug("Error closing active proxy connection", zap.Error(err))
			}
		}

		// Wait until the accept loop and all connection handlers exit before
		// closing the underlying gRPC connection pool.
		proxy.wg.Wait()

		if err := proxy.client.close(); err != nil {
			logger.Error("Error closing Spanner adapter client", zap.Error(err))
		}
	})
}
