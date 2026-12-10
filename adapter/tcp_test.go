//go:build unit
// +build unit

/*
Copyright 2026 Google LLC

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
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/spanner/adapter/apiv1/adapterpb"
	"github.com/datastax/go-cassandra-native-protocol/frame"
	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/googleapis/go-spanner-cassandra/logger"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

type stubProtocol struct{}

func (stubProtocol) Name() string {
	return "cassandra"
}

func initTestLogger(t *testing.T) {
	t.Helper()

	if err := logger.SetupGlobalLogger("error"); err != nil {
		t.Fatalf("SetupGlobalLogger() error:\n Want: nil\n  Got: %v", err)
	}
}

func newTestGRPCConn(t *testing.T, target string) *grpc.ClientConn {
	t.Helper()

	conn, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient() error:\n Want: nil\n  Got: %v", err)
	}
	t.Cleanup(func() {
		if conn.GetState() == connectivity.Shutdown {
			return
		}
		if closeErr := conn.Close(); closeErr != nil {
			t.Errorf("grpc.ClientConn.Close() error:\n Want: nil\n  Got: %v", closeErr)
		}
	})
	return conn
}

func testClientOptions(conn *grpc.ClientConn) []option.ClientOption {
	return []option.ClientOption{
		option.WithGRPCConn(conn),
		option.WithoutAuthentication(),
		internaloption.SkipDialSettingsValidation(),
	}
}

func encodeOptionsFrame(t *testing.T) []byte {
	t.Helper()

	requestFrame := &frame.Frame{
		Header: &frame.Header{
			Version:  primitive.ProtocolVersion4,
			StreamId: 1,
			OpCode:   primitive.OpCodeOptions,
		},
		Body: &frame.Body{
			Message: &message.Options{},
		},
	}
	var buffer bytes.Buffer
	if err := codec.EncodeFrame(requestFrame, &buffer); err != nil {
		t.Fatalf("EncodeFrame() error:\n Want: nil\n  Got: %v", err)
	}
	return buffer.Bytes()
}

func waitForChannel(t *testing.T, ch <-chan struct{}, timeout time.Duration, description string) {
	t.Helper()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-ch:
	case <-timer.C:
		t.Fatalf("timed out waiting for %s after %v", description, timeout)
	}
}

func TestNewTCPProxy_TLSValidationBeforeClientCreation(t *testing.T) {
	t.Cleanup(ResetGrpcFuncs())

	initTestLogger(t)
	missingCAFile := filepath.Join(t.TempDir(), "missing-ca.pem")
	missingCertFile := filepath.Join(t.TempDir(), "missing-cert.pem")
	missingKeyFile := filepath.Join(t.TempDir(), "missing-key.pem")

	tests := []struct {
		name             string
		certFile         string
		keyFile          string
		wantErrSubstring string
	}{
		{
			name:             "OnlyCertSpecified",
			certFile:         missingCertFile,
			keyFile:          "",
			wantErrSubstring: "both ProxyTLSCertFile and ProxyTLSKeyFile must be specified",
		},
		{
			name:             "OnlyKeySpecified",
			certFile:         "",
			keyFile:          missingKeyFile,
			wantErrSubstring: "both ProxyTLSCertFile and ProxyTLSKeyFile must be specified",
		},
		{
			name:             "MissingKeyPairFiles",
			certFile:         missingCertFile,
			keyFile:          missingKeyFile,
			wantErrSubstring: "failed to load proxy TLS key pair",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var createSessionCalls atomic.Int32
			CreateSessionGrpc = func(ctx context.Context, req *adapterpb.CreateSessionRequest, cl *AdapterClient) (*adapterpb.Session, error) {
				createSessionCalls.Add(1)
				return &adapterpb.Session{Name: "unexpected-session"}, nil
			}

			// Omni with a missing CA file causes newAdapterClient to fail before
			// CreateSessionGrpc, verifying proxy TLS validation runs before client creation.
			proxy, err := NewTCPProxy(Options{
				DatabaseUri:      "projects/test/instances/test/databases/test",
				TCPEndpoint:      "127.0.0.1:0",
				Protocol:         stubProtocol{},
				InstanceType:     Omni,
				CaCertificate:    missingCAFile,
				ProxyTLSCertFile: test.certFile,
				ProxyTLSKeyFile:  test.keyFile,
			})
			if proxy != nil {
				proxy.Close()
			}
			if err == nil {
				t.Fatalf("NewTCPProxy() error:\n Want: error containing %q\n  Got: nil", test.wantErrSubstring)
			}
			if !strings.Contains(err.Error(), test.wantErrSubstring) {
				w, g := test.wantErrSubstring, err.Error()
				t.Fatalf("NewTCPProxy() error mismatch:\n Want: substring %q\n  Got: %q", w, g)
			}
			if w, g := int32(0), createSessionCalls.Load(); w != g {
				t.Fatalf("CreateSessionGrpc call count mismatch:\n Want: %v\n  Got: %v", w, g)
			}
		})
	}
}

func TestNewTCPProxy_ClosesClientOnStartupFailure(t *testing.T) {
	t.Cleanup(ResetGrpcFuncs())

	initTestLogger(t)
	sessionErr := errors.New("create session failed")

	tests := []struct {
		name  string
		setup func(t *testing.T) Options
	}{
		{
			name: "CreateSessionFailure",
			setup: func(t *testing.T) Options {
				t.Helper()

				CreateSessionGrpc = func(ctx context.Context, req *adapterpb.CreateSessionRequest, cl *AdapterClient) (*adapterpb.Session, error) {
					return nil, sessionErr
				}
				return Options{
					DatabaseUri: "projects/test/instances/test/databases/test",
					TCPEndpoint: "127.0.0.1:0",
					Protocol:    stubProtocol{},
				}
			},
		},
		{
			name: "ListenFailure",
			setup: func(t *testing.T) Options {
				t.Helper()

				MockCreateSessionGrpc()
				occupiedListener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatalf("net.Listen() error:\n Want: nil\n  Got: %v", err)
				}
				t.Cleanup(func() {
					if closeErr := occupiedListener.Close(); closeErr != nil {
						t.Errorf("occupiedListener.Close() error:\n Want: nil\n  Got: %v", closeErr)
					}
				})
				return Options{
					DatabaseUri: "projects/test/instances/test/databases/test",
					TCPEndpoint: occupiedListener.Addr().String(),
					Protocol:    stubProtocol{},
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			grpcConn := newTestGRPCConn(t, "127.0.0.1:1")
			opts := test.setup(t)
			opts.GoogleApiOpts = testClientOptions(grpcConn)

			proxy, err := NewTCPProxy(opts)
			if proxy != nil {
				proxy.Close()
			}
			if err == nil {
				t.Fatalf("NewTCPProxy() error:\n Want: non-nil\n  Got: nil")
			}
			if w, g := connectivity.Shutdown, grpcConn.GetState(); w != g {
				t.Fatalf("gRPC connection state after startup failure mismatch:\n Want: %v\n  Got: %v", w, g)
			}
		})
	}
}

func TestTCPProxy_CloseTerminatesIdleConnectionAndClosesClient(t *testing.T) {
	t.Cleanup(ResetGrpcFuncs())

	initTestLogger(t)
	MockCreateSessionGrpc()
	MockAdaptMessageGrpc(false)

	var nilProxy *TCPProxy
	nilProxy.Close()

	grpcConn := newTestGRPCConn(t, "127.0.0.1:1")
	proxy, err := NewTCPProxy(Options{
		DatabaseUri:   "projects/test/instances/test/databases/test",
		TCPEndpoint:   "127.0.0.1:0",
		Protocol:      stubProtocol{},
		GoogleApiOpts: testClientOptions(grpcConn),
	})
	if err != nil {
		t.Fatalf("NewTCPProxy() error:\n Want: nil\n  Got: %v", err)
	}
	var closeStarted atomic.Bool
	defer func() {
		if !closeStarted.Load() {
			proxy.Close()
		}
	}()

	clientConn, err := net.DialTimeout("tcp", proxy.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("net.DialTimeout() error:\n Want: nil\n  Got: %v", err)
	}
	defer clientConn.Close()

	// Complete one OPTIONS exchange so the server goroutine is registered and
	// blocked waiting for the next frame before Close is called.
	if _, err := clientConn.Write(encodeOptionsFrame(t)); err != nil {
		t.Fatalf("clientConn.Write() error:\n Want: nil\n  Got: %v", err)
	}
	if err := clientConn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("clientConn.SetReadDeadline() error:\n Want: nil\n  Got: %v", err)
	}
	if _, err := codec.DecodeFrame(clientConn); err != nil {
		t.Fatalf("codec.DecodeFrame() error:\n Want: nil\n  Got: %v", err)
	}

	closeStarted.Store(true)
	closeDone := make(chan struct{})
	go func() {
		proxy.Close()
		close(closeDone)
	}()
	waitForChannel(t, closeDone, 5*time.Second, "proxy.Close() with idle connection")

	if err := clientConn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("clientConn.SetReadDeadline() error:\n Want: nil\n  Got: %v", err)
	}
	buffer := make([]byte, 1)
	if _, err := clientConn.Read(buffer); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("clientConn.Read() after proxy.Close():\n Want: connection-closed error\n  Got: %v", err)
	}
	if w, g := connectivity.Shutdown, grpcConn.GetState(); w != g {
		t.Fatalf("gRPC connection state after Close mismatch:\n Want: %v\n  Got: %v", w, g)
	}

	// Verify repeated Close calls succeed without panicking or blocking.
	proxy.Close()
}

func TestTCPProxy_CloseCancelsInFlightRequestBeforeClosingClient(t *testing.T) {
	t.Cleanup(ResetGrpcFuncs())

	initTestLogger(t)
	MockCreateSessionGrpc()

	grpcConn := newTestGRPCConn(t, "127.0.0.1:1")
	requestStarted := make(chan struct{})
	handlerSawCancel := make(chan struct{})
	releaseHandler := make(chan struct{})
	var stateBeforeRelease atomic.Int32

	AdaptMessageGrpc = func(
		ctx context.Context,
		req *adapterpb.AdaptMessageRequest,
		cl *AdapterClient,
	) (adapterpb.Adapter_AdaptMessageClient, error) {
		close(requestStarted)
		<-ctx.Done()
		stateBeforeRelease.Store(int32(grpcConn.GetState()))
		close(handlerSawCancel)
		<-releaseHandler
		return nil, ctx.Err()
	}

	proxy, err := NewTCPProxy(Options{
		DatabaseUri:   "projects/test/instances/test/databases/test",
		TCPEndpoint:   "127.0.0.1:0",
		Protocol:      stubProtocol{},
		GoogleApiOpts: testClientOptions(grpcConn),
	})
	if err != nil {
		t.Fatalf("NewTCPProxy() error:\n Want: nil\n  Got: %v", err)
	}
	var closeStarted atomic.Bool
	defer func() {
		if !closeStarted.Load() {
			proxy.Close()
		}
	}()
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			close(releaseHandler)
		})
	}
	// Release the stubbed handler before any deferred proxy.Close runs on early failure.
	defer release()

	clientConn, err := net.DialTimeout("tcp", proxy.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("net.DialTimeout() error:\n Want: nil\n  Got: %v", err)
	}
	defer clientConn.Close()

	if _, err := clientConn.Write(encodeOptionsFrame(t)); err != nil {
		t.Fatalf("clientConn.Write() error:\n Want: nil\n  Got: %v", err)
	}
	waitForChannel(t, requestStarted, 5*time.Second, "in-flight AdaptMessageGrpc call")

	closeStarted.Store(true)
	closeDoneFirst := make(chan struct{})
	closeDoneSecond := make(chan struct{})
	go func() {
		proxy.Close()
		close(closeDoneFirst)
	}()
	go func() {
		proxy.Close()
		close(closeDoneSecond)
	}()

	waitForChannel(t, handlerSawCancel, 5*time.Second, "request context cancellation")

	if gotState := connectivity.State(stateBeforeRelease.Load()); gotState == connectivity.Shutdown {
		t.Fatalf("gRPC connection closed while request handler was still running:\n Want: state != %v\n  Got: %v", connectivity.Shutdown, gotState)
	}
	select {
	case <-closeDoneFirst:
		t.Fatalf("first proxy.Close() returned before in-flight handler exited")
	case <-closeDoneSecond:
		t.Fatalf("second proxy.Close() returned before in-flight handler exited")
	default:
	}

	release()
	waitForChannel(t, closeDoneFirst, 5*time.Second, "first proxy.Close()")
	waitForChannel(t, closeDoneSecond, 5*time.Second, "second proxy.Close()")

	if w, g := connectivity.Shutdown, grpcConn.GetState(); w != g {
		t.Fatalf("gRPC connection state after Close mismatch:\n Want: %v\n  Got: %v", w, g)
	}
}

type fakeAdapterServer struct {
	adapterpb.UnimplementedAdapterServer
	startOnce      sync.Once
	cancelOnce     sync.Once
	streamStarted  chan struct{}
	streamCanceled chan struct{}
}

func (server *fakeAdapterServer) CreateSession(
	context.Context,
	*adapterpb.CreateSessionRequest,
) (*adapterpb.Session, error) {
	return &adapterpb.Session{
		Name: "projects/test/instances/test/databases/test/sessions/test",
	}, nil
}

func (server *fakeAdapterServer) AdaptMessage(
	_ *adapterpb.AdaptMessageRequest,
	stream adapterpb.Adapter_AdaptMessageServer,
) error {
	// Send an empty payload message so the proxy completes stream setup and blocks
	// in pbCli.Recv() inside writeGrpcResponseToTcp until Close cancels the context.
	if err := stream.Send(&adapterpb.AdaptMessageResponse{}); err != nil {
		return err
	}
	server.startOnce.Do(func() {
		close(server.streamStarted)
	})
	<-stream.Context().Done()
	server.cancelOnce.Do(func() {
		close(server.streamCanceled)
	})
	return stream.Context().Err()
}

func TestTCPProxy_CloseCancelsRealGRPCStream(t *testing.T) {
	initTestLogger(t)

	grpcListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error:\n Want: nil\n  Got: %v", err)
	}
	fakeServer := &fakeAdapterServer{
		streamStarted:  make(chan struct{}),
		streamCanceled: make(chan struct{}),
	}
	grpcServer := grpc.NewServer()
	adapterpb.RegisterAdapterServer(grpcServer, fakeServer)
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- grpcServer.Serve(grpcListener)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()

		select {
		case serveErr := <-serveErrCh:
			if serveErr != nil {
				t.Errorf("grpcServer.Serve() error:\n Want: nil\n  Got: %v", serveErr)
			}
		case <-timer.C:
			t.Errorf("timed out waiting for fake gRPC server to stop")
		}
	})

	grpcConn := newTestGRPCConn(t, grpcListener.Addr().String())
	proxy, err := NewTCPProxy(Options{
		DatabaseUri:   "projects/test/instances/test/databases/test",
		TCPEndpoint:   "127.0.0.1:0",
		Protocol:      stubProtocol{},
		GoogleApiOpts: testClientOptions(grpcConn),
	})
	if err != nil {
		t.Fatalf("NewTCPProxy() error:\n Want: nil\n  Got: %v", err)
	}
	var closeStarted atomic.Bool
	defer func() {
		if !closeStarted.Load() {
			proxy.Close()
		}
	}()

	clientConn, err := net.DialTimeout("tcp", proxy.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("net.DialTimeout() error:\n Want: nil\n  Got: %v", err)
	}
	defer clientConn.Close()

	if _, err := clientConn.Write(encodeOptionsFrame(t)); err != nil {
		t.Fatalf("clientConn.Write() error:\n Want: nil\n  Got: %v", err)
	}
	waitForChannel(t, fakeServer.streamStarted, 5*time.Second, "fake gRPC AdaptMessage stream start")

	closeStarted.Store(true)
	closeDone := make(chan struct{})
	go func() {
		proxy.Close()
		close(closeDone)
	}()
	waitForChannel(t, fakeServer.streamCanceled, 5*time.Second, "server stream cancellation")
	waitForChannel(t, closeDone, 5*time.Second, "proxy.Close() with active gRPC stream")

	if err := clientConn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("clientConn.SetReadDeadline() error:\n Want: nil\n  Got: %v", err)
	}
	buffer := make([]byte, 16)
	bytesRead, readErr := clientConn.Read(buffer)
	if w, g := 0, bytesRead; w != g {
		t.Fatalf("unexpected bytes written to client during proxy shutdown:\n Want: %v\n  Got: %v (%x)", w, g, buffer[:bytesRead])
	}
	if readErr == nil || errors.Is(readErr, os.ErrDeadlineExceeded) {
		t.Fatalf("clientConn.Read() after proxy.Close():\n Want: connection-closed error\n  Got: %v", readErr)
	}
	if w, g := connectivity.Shutdown, grpcConn.GetState(); w != g {
		t.Fatalf("gRPC connection state after Close mismatch:\n Want: %v\n  Got: %v", w, g)
	}
}
