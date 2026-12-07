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
	"crypto/x509"
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	vkit "cloud.google.com/go/spanner/adapter/apiv1"
	"cloud.google.com/go/spanner/adapter/apiv1/adapterpb"
	"github.com/googleapis/gax-go/v2"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	"google.golang.org/grpc"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	_ "google.golang.org/grpc/xds/googledirectpath"

	// Install RLS load balancer policy, which is needed for gRPC RLS.
	_ "google.golang.org/grpc/balancer/rls"
)

const (
	// universeDomainEnvVar is the environment variable for configuring the
	// Cloud universe domain when not set explicitly via Options or GoogleApiOpts.
	universeDomainEnvVar = "GOOGLE_CLOUD_UNIVERSE_DOMAIN"
	// useMTLSEndpointEnvVar controls whether Google API clients use mTLS endpoints.
	useMTLSEndpointEnvVar = "GOOGLE_API_USE_MTLS_ENDPOINT"
	// current version
	version = "0.7.5" // x-release-please-version
	// resourcePrefixHeader is the name of the metadata header used to indicate
	// the resource being operated on.
	resourcePrefixHeader = "google-cloud-resource-prefix"
	// routeToLeaderHeader is the name of the metadata header if given
	// batch/execute/query message need to route to leader.
	routeToLeaderHeader       = "x-goog-spanner-route-to-leader"
	requestsCompressionHeader = "x-response-encoding"
)

var (
	// SessionRefreshTimeInterval defines the interval for refreshing Adapter
	// sessions. Adapter Sessions have a 7-day lifetime and are refreshed 1 day
	// before expiry to provide a buffer against potential delays.
	SessionRefreshTimeInterval = 6 * 24 * time.Hour
	CreateSessionGrpc          = func(ctx context.Context, req *adapterpb.CreateSessionRequest, cl *AdapterClient) (*adapterpb.Session, error) {
		var md metadata.MD
		resp, err := cl.gapicClient.CreateSession(
			ctx,
			req,
			gax.WithGRPCOptions(grpc.Header(&md)),
		)
		if err != nil {
			return nil, err
		}
		return resp, nil
	}
	validDBPattern = regexp.MustCompile(
		"^projects/(?P<project>[^/]+)/instances/(?P<instance>[^/]+)/databases/(?P<database>[^/]+)$",
	)
)

// The adapterClient encapsulates the gRPC connection / adapter stub creation.
// It is also responsible for refreshing the multiplexed session.
type AdapterClient struct {
	opts        Options
	gapicClient *vkit.Client
	md          metadata.MD

	mu      sync.RWMutex
	session session
}

type session struct {
	name       string
	createTime time.Time
}

func contextWithOutgoingMetadata(
	ctx context.Context,
	md metadata.MD,
	enableRouteToLeader bool,
) context.Context {
	existing, ok := metadata.FromOutgoingContext(ctx)
	if ok {
		md = metadata.Join(existing, md)
	}
	if enableRouteToLeader {
		md = metadata.Join(md, metadata.Pairs(routeToLeaderHeader, "true"))
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func parseDatabaseName(
	db string,
) (project, instance, database string, err error) {
	matches := validDBPattern.FindStringSubmatch(db)
	if len(matches) == 0 {
		return "", "", "", fmt.Errorf(
			"failed to parse database name from %q according to pattern %q",
			db,
			validDBPattern.String(),
		)
	}
	return matches[1], matches[2], matches[3], nil
}

func newAdapterClient(
	ctx context.Context,
	opts Options,
) (*AdapterClient, error) {
	if opts.ExperimentalHost {
		opts.InstanceType = Omni
	}
	// Create a client.
	cl := &AdapterClient{
		opts: opts,
		md:   metadata.Pairs(resourcePrefixHeader, opts.DatabaseUri),
	}

	var err error
	// Build grpc options.
	dialOpts, err := getAllClientOpts(opts)
	if err != nil {
		return nil, err
	}

	// Create a default gapic client.
	cl.gapicClient, err = vkit.NewClient(ctx, dialOpts...)
	if err != nil {
		return nil, err
	}
	return cl, nil
}

// TODO: Export a generated client opts function from
// google-cloud-go/spanner/adapter rather than manually constructing here
func generatedGRPCClientOptions() []option.ClientOption {
	return []option.ClientOption{
		internaloption.WithDefaultEndpoint("spanner.googleapis.com:443"),
		internaloption.WithDefaultEndpointTemplate("spanner.UNIVERSE_DOMAIN:443"),
		internaloption.WithDefaultMTLSEndpoint(defaultMTLSEndpoint("spanner")),
		internaloption.WithDefaultUniverseDomain("googleapis.com"),
		internaloption.WithDefaultAudience("https://spanner.googleapis.com/"),
		internaloption.WithDefaultScopes(vkit.DefaultAuthScopes()...),
		internaloption.EnableJwtWithScope(),
		internaloption.EnableNewAuthLibrary(),
		option.WithGRPCDialOption(grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(math.MaxInt32))),
	}
}

// createSpannerOmniCredentials is only supported for connecting to Spanner
// Omni. It reads the provided CA certificate file and optionally the client
// certificate and key files to set up TLS or mutual TLS credentials, and
// creates gRPC dial options to connect to an Omni endpoint.
func createSpannerOmniCredentials(caCertFile, clientCertificateFile, clientCertificateKey string) (option.ClientOption, error) {
	if caCertFile == "" {
		return nil, nil
	}
	ca, err := os.ReadFile(caCertFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read CA certificate file: %w", err)
	}
	capool := x509.NewCertPool()
	if !capool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("failed to append the CA certificate to CA pool")
	}

	if clientCertificateFile != "" && clientCertificateKey != "" {
		// Setting up mutual TLS with both the CA certificate and client certificate.
		cert, err := tls.LoadX509KeyPair(clientCertificateFile, clientCertificateKey)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate/key: %w", err)
		}
		creds := credentials.NewTLS(&tls.Config{
			RootCAs:      capool,
			Certificates: []tls.Certificate{cert},
		})
		return option.WithGRPCDialOption(grpc.WithTransportCredentials(creds)), nil
	}
	if clientCertificateFile != "" || clientCertificateKey != "" {
		return nil, fmt.Errorf("both client certificate and key must be provided for mTLS, but only one was provided")
	}

	// Setting up TLS with only the CA certificate.
	creds := credentials.NewTLS(&tls.Config{RootCAs: capool})
	return option.WithGRPCDialOption(grpc.WithTransportCredentials(creds)), nil
}

// containsWhitespace reports whether s contains any Unicode whitespace rune.
func containsWhitespace(s string) bool {
	return strings.IndexFunc(s, unicode.IsSpace) != -1
}

// isMTLSEndpointAlways reports whether mTLS endpoints are explicitly forced via
// GOOGLE_API_USE_MTLS_ENDPOINT="always" (case-insensitive, without trimming).
func isMTLSEndpointAlways() bool {
	return strings.ToLower(os.Getenv(useMTLSEndpointEnvVar)) == "always"
}

// defaultMTLSEndpoint returns the UNIVERSE_DOMAIN-templated mTLS endpoint for a
// Google Cloud service. Including UNIVERSE_DOMAIN ensures custom universe
// domains resolve to their own domain instead of *.googleapis.com, while
// keeping the plain template unless mTLS is explicitly forced preserves
// plain-TLS routing in googleapis.com on hosts with local client certificates.
func defaultMTLSEndpoint(service string) string {
	if isMTLSEndpointAlways() {
		return fmt.Sprintf("%s.mtls.UNIVERSE_DOMAIN:443", service)
	}
	return fmt.Sprintf("%s.UNIVERSE_DOMAIN:443", service)
}

// normalizeSpannerEndpoint trims outer whitespace from an explicit endpoint and
// fails closed on blank or internal-whitespace values. An empty input means
// unset so GAPIC clients resolve spanner.<universe_domain>:443.
func normalizeSpannerEndpoint(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("SpannerEndpoint must not be blank")
	}
	if containsWhitespace(trimmed) {
		return "", fmt.Errorf("SpannerEndpoint %q must not contain whitespace", raw)
	}
	return trimmed, nil
}

// resolveUniverseDomain resolves the effective universe domain from an explicit
// option or GOOGLE_CLOUD_UNIVERSE_DOMAIN, trimming outer whitespace and failing
// closed on blank or internal-whitespace values. An empty return means unset so
// lower layers default to googleapis.com.
func resolveUniverseDomain(explicit string) (string, error) {
	if explicit != "" {
		trimmed := strings.TrimSpace(explicit)
		if trimmed == "" {
			return "", fmt.Errorf("UniverseDomain must not be blank")
		}
		if containsWhitespace(trimmed) {
			return "", fmt.Errorf("UniverseDomain %q must not contain whitespace", explicit)
		}
		return trimmed, nil
	}

	envVal := os.Getenv(universeDomainEnvVar)
	if envVal == "" {
		return "", nil
	}
	trimmed := strings.TrimSpace(envVal)
	if trimmed == "" {
		return "", fmt.Errorf("%s must not be blank", universeDomainEnvVar)
	}
	if containsWhitespace(trimmed) {
		return "", fmt.Errorf("%s %q must not contain whitespace", universeDomainEnvVar, envVal)
	}
	return trimmed, nil
}

// Combines the default options from the generated client, the default options
// of the hand-written client and the user options to one list of options.
// Precedence: user provided GoogleApiOpts > clientDefaultOpts >
// generatedDefaultOpts
func getAllClientOpts(
	opts Options,
) ([]option.ClientOption, error) {
	endpoint, err := normalizeSpannerEndpoint(opts.SpannerEndpoint)
	if err != nil {
		return nil, err
	}
	universeDomain, err := resolveUniverseDomain(opts.UniverseDomain)
	if err != nil {
		return nil, err
	}

	generatedDefaultOpts := generatedGRPCClientOptions()
	clientDefaultOpts := []option.ClientOption{
		option.WithGRPCConnectionPool(opts.NumGrpcChannels),
		option.WithUserAgent(
			fmt.Sprintf("go-spanner-cassandra/v%s", version),
		),
		internaloption.AllowNonDefaultServiceAccount(true),
	}
	if endpoint != "" {
		clientDefaultOpts = append(clientDefaultOpts, option.WithEndpoint(endpoint))
	}
	if universeDomain != "" {
		// Propagate the resolved universe domain explicitly so both
		// transport endpoint templating and credential validation see it even
		// on auth library versions where transport ignores the env var.
		clientDefaultOpts = append(clientDefaultOpts, option.WithUniverseDomain(universeDomain))
	}

	if enableDirectPathXds, _ := strconv.ParseBool(os.Getenv("GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS")); enableDirectPathXds {
		clientDefaultOpts = append(
			clientDefaultOpts,
			internaloption.EnableDirectPath(true),
			internaloption.EnableDirectPathXds(),
		)
	}
	if opts.InstanceType == Omni {
		clientDefaultOpts = append(clientDefaultOpts, option.WithoutAuthentication())
		credOpts, err := createSpannerOmniCredentials(opts.CaCertificate, opts.ClientCertificate, opts.ClientKey)
		if err != nil {
			return nil, err
		}
		if credOpts != nil {
			clientDefaultOpts = append(clientDefaultOpts, credOpts)
		}
	}
	if opts.UsePlainText {
		clientDefaultOpts = append(
			clientDefaultOpts,
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		)
	}

	allDefaultOpts := append(generatedDefaultOpts, clientDefaultOpts...)

	return append(allDefaultOpts, opts.GoogleApiOpts...), nil
}

func (cl *AdapterClient) getMetadata() metadata.MD {
	return cl.md
}

func (cl *AdapterClient) getSession() session {
	return cl.session
}

func (cl *AdapterClient) setSession(s session) {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	cl.session = s
}

func (cl *AdapterClient) createSession(ctx context.Context,
	opts Options) error {
	req := &adapterpb.CreateSessionRequest{
		Parent:  opts.DatabaseUri,
		Session: &adapterpb.Session{},
	}

	err := RunCreateAdapterSessionWithRetry(
		ctx,
		func(ctx context.Context) error {
			createTime := time.Now()
			ctxWithMd := contextWithOutgoingMetadata(
				ctx,
				cl.getMetadata(),
				false,
			)
			resp, err := CreateSessionGrpc(
				ctxWithMd,
				req,
				cl,
			)
			if err != nil {
				return err
			}
			cl.setSession(session{resp.Name, createTime})
			return nil
		},
	)
	if err != nil {
		return err
	}
	return nil
}

// Gets the current Adapter session that should be used for all requests.
// Refresh the session if the current session is about to expire.
func (cl *AdapterClient) getOrRefreshSession(
	ctx context.Context,
) (session, error) {
	currentSession := cl.getSession()

	if time.Now().
		After(currentSession.createTime.Add(SessionRefreshTimeInterval)) {
		if err := cl.createSession(ctx, cl.opts); err != nil {
			return session{}, err
		}
		return cl.getSession(), nil
	}
	return currentSession, nil
}
