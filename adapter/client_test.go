//go:build unit
// +build unit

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

package adapter

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	vkit "cloud.google.com/go/spanner/adapter/apiv1"
	"cloud.google.com/go/spanner/adapter/apiv1/adapterpb"
	"github.com/stretchr/testify/assert"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
)

func TestGetOrRefreshSession(t *testing.T) {
	origRefreshInterval := SessionRefreshTimeInterval
	t.Cleanup(func() {
		SessionRefreshTimeInterval = origRefreshInterval
	})
	t.Cleanup(ResetGrpcFuncs())
	MockCreateSessionGrpc("refreshed-session")
	ctx := context.Background()

	tests := []struct {
		name            string
		initialSession  session
		refreshInterval time.Duration
		wantSession     session
	}{
		{
			name: "Session exists and is valid",
			initialSession: session{
				name:       "valid-session",
				createTime: time.Now(),
			},
			refreshInterval: 10 * time.Hour,
			wantSession:     session{name: "valid-session"},
		},
		{
			name: "Session needs refresh",
			initialSession: session{
				name:       "about-to-expire-session",
				createTime: time.Now().Add(-time.Hour),
			},
			refreshInterval: 1 * time.Second,
			wantSession:     session{name: "refreshed-session"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			SessionRefreshTimeInterval = tt.refreshInterval
			cl, err := newAdapterClient(context.Background(), Options{
				DatabaseUri:   "test",
				GoogleApiOpts: SkipAuthOpts,
			})
			assert.NoError(t, err)
			t.Cleanup(func() {
				assert.NoError(t, cl.close())
			})
			cl.session = tt.initialSession
			gotSession, err := cl.getOrRefreshSession(ctx)
			assert.NoError(t, err)
			if gotSession.name != tt.wantSession.name {
				t.Errorf(
					"getOrRefreshSession() session name = %v, want %v",
					gotSession.name,
					tt.wantSession.name,
				)
			}

		})
	}
}

func TestGetAllClientOpts(t *testing.T) {
	t.Parallel()
	opts := Options{}
	clientOpts, err := getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)

	opts.SpannerEndpoint = "some.endpoint"
	clientOpts, err = getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)

	opts.UsePlainText = true
	clientOpts, err = getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)

	opts.UsePlainText = false
	opts.InstanceType = Omni
	clientOpts, err = getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)
}

func TestGetAllClientOpts_ExperimentalHostDeprecatedButWorks(t *testing.T) {
	t.Parallel()
	opts := Options{
		ExperimentalHost: true,
	}
	clientOpts, err := getAllClientOpts(opts)
	assert.NoError(t, err)
	assert.NotEmpty(t, clientOpts)
}

func TestCreateSpannerOmniNoCredentials(t *testing.T) {
	t.Parallel()
	creds, err := createSpannerOmniCredentials("", "", "")
	assert.NoError(t, err)
	assert.Nil(t, creds)
}

func createDummyCerts(t *testing.T) (caFile, certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	caFile = filepath.Join(dir, "ca.crt")
	certFile = filepath.Join(dir, "client.crt")
	keyFile = filepath.Join(dir, "client.key")

	// Simplified dummy content, not valid certs
	assert.NoError(t, os.WriteFile(caFile, []byte("CA CERT"), 0644))
	assert.NoError(t, os.WriteFile(certFile, []byte("CLIENT CERT"), 0644))
	assert.NoError(t, os.WriteFile(keyFile, []byte("CLIENT KEY"), 0644))
	return
}

func TestCreateSpannerOmniCredentials(t *testing.T) {
	caFile, certFile, keyFile := createDummyCerts(t)

	tests := []struct {
		name       string
		caCert     string
		clientCert string
		clientKey  string
		wantErr    bool
		expectTLS  bool
		expectMTLS bool
	}{
		{
			name:    "No certs",
			wantErr: false,
		},
		{
			name:    "CA cert only - invalid content",
			caCert:  caFile, // Will fail to parse as PEM
			wantErr: true,
		},
		{
			name:       "Client cert without key",
			caCert:     caFile,
			clientCert: certFile,
			wantErr:    true,
		},
		{
			name:      "Client key without cert",
			caCert:    caFile,
			clientKey: keyFile,
			wantErr:   true,
		},
		{
			name:       "All certs - invalid content",
			caCert:     caFile,
			clientCert: certFile,
			clientKey:  keyFile,
			wantErr:    true, // Will fail to load key pair
		},
		// Success cases are hard to test without valid PEM data
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opt, err := createSpannerOmniCredentials(tt.caCert, tt.clientCert, tt.clientKey)
			if (err != nil) != tt.wantErr {
				t.Errorf("createSpannerOmniCredentials() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && tt.caCert != "" {
				assert.NotNil(t, opt, "Expected a ClientOption to be returned")
			} else if !tt.wantErr && tt.caCert == "" {
				assert.Nil(t, opt, "Expected nil option when no CA cert")
			}
		})
	}
}

const (
	testUniverseDomainEnvVar     = "GOOGLE_CLOUD_UNIVERSE_DOMAIN"
	testEnableDirectAccessEnvVar = "GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS"
)

func clearRoutingEnv(t *testing.T) {
	t.Helper()

	t.Setenv(testUniverseDomainEnvVar, "")
	t.Setenv(useMTLSEndpointEnvVar, "")
	t.Setenv(legacyUseMTLSEnvVar, "")
	t.Setenv(useClientCertEnvVar, "false")
	t.Setenv(useS2AEnvVar, "")
	t.Setenv(testEnableDirectAccessEnvVar, "")
	t.Setenv("GOOGLE_API_GO_EXPERIMENTAL_DISABLE_NEW_AUTH_LIB", "")
}

func stubClientCertSource() option.ClientCertSource {
	return func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &tls.Certificate{}, nil
	}
}

func closeAdapterClient(t *testing.T, client *AdapterClient) {
	t.Helper()

	if err := client.gapicClient.Close(); err != nil {
		t.Errorf("gapicClient.Close() failed: %v", err)
	}
}

func TestNewAdapterClientTargetResolution(t *testing.T) {
	maxLengthLabel := strings.Repeat("a", 63) + ".example.com"
	// "spanner." (8 bytes) + 245 bytes = 253 bytes, the maximum DNS hostname length.
	domainAtHostLimit := strings.Repeat("a.", 122) + "a"

	tests := []struct {
		name              string
		opts              Options
		envUniverseDomain string
		envMTLSEndpoint   string
		envLegacyMTLS     string
		envUseClientCert  string
		envUseS2A         string
		disableNewAuthLib bool
		withClientCert    bool
		wantTarget        string
	}{
		{
			name:       "default universe with unset env",
			wantTarget: "spanner.googleapis.com:443",
		},
		{
			name:            "default universe with mtls always",
			envMTLSEndpoint: "always",
			wantTarget:      "spanner.mtls.googleapis.com:443",
		},
		{
			name:            "default universe with mtls always uppercase",
			envMTLSEndpoint: "ALWAYS",
			wantTarget:      "spanner.mtls.googleapis.com:443",
		},
		{
			name:          "default universe with legacy mtls always",
			envLegacyMTLS: "always",
			wantTarget:    "spanner.mtls.googleapis.com:443",
		},
		{
			name:            "mtls endpoint never overrides legacy mtls always",
			envMTLSEndpoint: "never",
			envLegacyMTLS:   "always",
			wantTarget:      "spanner.googleapis.com:443",
		},
		{
			name:             "default universe auto preserves mtls when client cert is present",
			envMTLSEndpoint:  "auto",
			envUseClientCert: "true",
			withClientCert:   true,
			wantTarget:       "spanner.mtls.googleapis.com:443",
		},
		{
			name:             "default universe never disables mtls when client cert is present",
			envMTLSEndpoint:  "never",
			envUseClientCert: "true",
			withClientCert:   true,
			wantTarget:       "spanner.googleapis.com:443",
		},
		{
			name:              "custom universe with hyphenated label from environment variable",
			envUniverseDomain: "my-universe.example.com",
			wantTarget:        "spanner.my-universe.example.com:443",
		},
		{
			name:              "custom universe from environment variable",
			envUniverseDomain: "universe.example.com",
			wantTarget:        "spanner.universe.example.com:443",
		},
		{
			name:              "custom universe allows mtls endpoint never overriding legacy mtls always",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "never",
			envLegacyMTLS:     "always",
			wantTarget:        "spanner.universe.example.com:443",
		},
		{
			name:              "custom universe allows mtls endpoint auto without client cert",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "auto",
			wantTarget:        "spanner.universe.example.com:443",
		},
		{
			name: "custom universe from client option",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("universe.example.com"),
				},
			},
			wantTarget: "spanner.universe.example.com:443",
		},
		{
			name:              "client option overrides valid environment universe domain",
			envUniverseDomain: "env.example.com",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("opt.example.com"),
				},
			},
			wantTarget: "spanner.opt.example.com:443",
		},
		{
			name:              "client option overrides invalid shadowed environment universe domain",
			envUniverseDomain: "   ",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("opt.example.com"),
				},
			},
			wantTarget: "spanner.opt.example.com:443",
		},
		{
			name:              "empty client option falls back to environment universe domain",
			envUniverseDomain: "universe.example.com",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain(""),
				},
			},
			wantTarget: "spanner.universe.example.com:443",
		},
		{
			name: "empty client option with unset env resolves to default universe",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain(""),
				},
			},
			wantTarget: "spanner.googleapis.com:443",
		},
		{
			name: "later universe domain option wins",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("first.example.com"),
					option.WithUniverseDomain("second.example.com"),
				},
			},
			wantTarget: "spanner.second.example.com:443",
		},
		{
			name:              "explicit googleapis option overrides custom environment universe domain",
			envUniverseDomain: "env.example.com",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("googleapis.com"),
				},
			},
			wantTarget: "spanner.googleapis.com:443",
		},
		{
			name: "repeated identical universe domain option is allowed",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("universe.example.com"),
					option.WithUniverseDomain("universe.example.com"),
				},
			},
			wantTarget: "spanner.universe.example.com:443",
		},
		{
			name:       "explicit spanner endpoint with query string is preserved",
			opts:       Options{SpannerEndpoint: "google-c2p:///spanner.googleapis.com?foo=bar"},
			wantTarget: "google-c2p:///spanner.googleapis.com?foo=bar",
		},
		{
			name:       "explicit spanner endpoint",
			opts:       Options{SpannerEndpoint: "custom.example.com:443"},
			wantTarget: "custom.example.com:443",
		},
		{
			name: "matching spanner endpoint and client option",
			opts: Options{
				SpannerEndpoint: "custom.example.com:443",
				GoogleApiOpts: []option.ClientOption{
					option.WithEndpoint("custom.example.com:443"),
				},
			},
			wantTarget: "custom.example.com:443",
		},
		{
			name: "endpoint option overrides explicit spanner endpoint",
			opts: Options{
				SpannerEndpoint: "first.example.com:443",
				GoogleApiOpts: []option.ClientOption{
					option.WithEndpoint("second.example.com:443"),
				},
			},
			wantTarget: "second.example.com:443",
		},
		{
			name: "empty endpoint option resets explicit spanner endpoint to universe default",
			opts: Options{
				SpannerEndpoint: "custom.example.com:443",
				GoogleApiOpts: []option.ClientOption{
					option.WithEndpoint(""),
				},
			},
			wantTarget: "spanner.googleapis.com:443",
		},
		{
			name: "later endpoint option overrides earlier endpoint option",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithEndpoint("first.example.com:443"),
					option.WithEndpoint("second.example.com:443"),
				},
			},
			wantTarget: "second.example.com:443",
		},
		{
			name: "explicit endpoint with custom universe domain",
			opts: Options{
				SpannerEndpoint: "regional-spanner.universe.example.com:443",
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("universe.example.com"),
				},
			},
			wantTarget: "regional-spanner.universe.example.com:443",
		},
		{
			name:            "explicit endpoint takes precedence over mtls always on default universe",
			envMTLSEndpoint: "always",
			opts:            Options{SpannerEndpoint: "custom.example.com:443"},
			wantTarget:      "custom.example.com:443",
		},
		{
			name:              "omni endpoint allowed with valid ambient universe domain",
			envUniverseDomain: "universe.example.com",
			opts: Options{
				InstanceType:    Omni,
				SpannerEndpoint: "localhost:9010",
			},
			wantTarget: "localhost:9010",
		},
		{
			name:              "omni with explicit endpoint skips non-default universe mtls env checks",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "always",
			envUseClientCert:  "true",
			envUseS2A:         "true",
			opts: Options{
				InstanceType:    Omni,
				SpannerEndpoint: "localhost:9010",
			},
			wantTarget: "localhost:9010",
		},
		{
			name:              "experimental host with explicit endpoint skips non-default universe mtls env checks",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "always",
			envUseClientCert:  "true",
			envUseS2A:         "true",
			opts: Options{
				ExperimentalHost: true,
				SpannerEndpoint:  "localhost:9010",
			},
			wantTarget: "localhost:9010",
		},
		{
			name:              "63-character universe domain label accepted",
			envUniverseDomain: maxLengthLabel,
			wantTarget:        "spanner." + maxLengthLabel + ":443",
		},
		{
			name:              "prefixed spanner host at exact 253-character limit accepted",
			envUniverseDomain: domainAtHostLimit,
			wantTarget:        "spanner." + domainAtHostLimit + ":443",
		},
		{
			name:              "single-label universe domain accepted matching RFC 1123",
			envUniverseDomain: "internal",
			wantTarget:        "spanner.internal:443",
		},
		{
			name:              "mixed-case universe domain accepted matching RFC 1123",
			envUniverseDomain: "Universe.Example.COM",
			wantTarget:        "spanner.Universe.Example.COM:443",
		},
		{
			name:              "legacy auth default universe",
			disableNewAuthLib: true,
			wantTarget:        "spanner.googleapis.com:443",
		},
		{
			name:              "legacy auth default universe with mtls always uses concrete hostname",
			envMTLSEndpoint:   "always",
			disableNewAuthLib: true,
			wantTarget:        "spanner.mtls.googleapis.com:443",
		},
		{
			name:              "legacy auth default universe with legacy mtls always uses concrete hostname",
			envLegacyMTLS:     "always",
			disableNewAuthLib: true,
			wantTarget:        "spanner.mtls.googleapis.com:443",
		},
		{
			name:              "legacy auth custom universe from environment variable",
			envUniverseDomain: "universe.example.com",
			disableNewAuthLib: true,
			wantTarget:        "spanner.universe.example.com:443",
		},
		{
			name:              "legacy auth custom universe from client option",
			disableNewAuthLib: true,
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("universe.example.com"),
				},
			},
			wantTarget: "spanner.universe.example.com:443",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			clearRoutingEnv(t)
			t.Setenv(testUniverseDomainEnvVar, test.envUniverseDomain)
			t.Setenv(useMTLSEndpointEnvVar, test.envMTLSEndpoint)
			t.Setenv(legacyUseMTLSEnvVar, test.envLegacyMTLS)
			if test.envUseClientCert != "" {
				t.Setenv(useClientCertEnvVar, test.envUseClientCert)
			}
			t.Setenv(useS2AEnvVar, test.envUseS2A)
			if test.disableNewAuthLib {
				t.Setenv("GOOGLE_API_GO_EXPERIMENTAL_DISABLE_NEW_AUTH_LIB", "true")
			}

			opts := test.opts
			apiOpts := make([]option.ClientOption, 0, len(test.opts.GoogleApiOpts)+5)
			apiOpts = append(
				apiOpts,
				option.WithoutAuthentication(),
				option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
			)
			if test.withClientCert {
				apiOpts = append(
					apiOpts,
					option.WithClientCertSource(stubClientCertSource()),
					internaloption.SkipDialSettingsValidation(),
				)
			}
			apiOpts = append(apiOpts, test.opts.GoogleApiOpts...)
			opts.GoogleApiOpts = apiOpts

			client, err := newAdapterClient(t.Context(), opts)
			if err != nil {
				t.Fatalf("newAdapterClient() unexpected error: %v", err)
			}
			t.Cleanup(func() {
				closeAdapterClient(t, client)
			})

			w, g := test.wantTarget, client.gapicClient.Connection().Target()
			if w != g {
				t.Fatalf("dial target mismatch:\n Want: %v\n  Got: %v", w, g)
			}
		})
	}
}

func TestNewAdapterClientValidationErrors(t *testing.T) {
	longLabel := strings.Repeat("a", 64) + ".example.com"
	// "spanner." (8 bytes) + 246 bytes = 254 bytes, exceeding the 253-byte DNS limit.
	domainExceedingHostLimit := strings.Repeat("a.", 122) + "ab"

	tests := []struct {
		name              string
		opts              Options
		envUniverseDomain string
		envMTLSEndpoint   string
		envLegacyMTLS     string
		envUseClientCert  string
		envUseS2A         string
		wantErrSubstr     string
	}{
		{
			name: "nil entry in GoogleApiOpts",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{nil},
			},
			wantErrSubstr: "GoogleApiOpts[0]",
		},
		{
			name:          "blank spanner endpoint",
			opts:          Options{SpannerEndpoint: "   "},
			wantErrSubstr: "SpannerEndpoint",
		},
		{
			name:          "leading whitespace spanner endpoint",
			opts:          Options{SpannerEndpoint: " spanner.example.com:443"},
			wantErrSubstr: "SpannerEndpoint",
		},
		{
			name:          "internal whitespace spanner endpoint",
			opts:          Options{SpannerEndpoint: "spanner.example.com :443"},
			wantErrSubstr: "SpannerEndpoint",
		},
		{
			name: "blank universe domain option",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{option.WithUniverseDomain("   ")},
			},
			wantErrSubstr: "invalid universe domain",
		},
		{
			name: "leading whitespace universe domain option",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{option.WithUniverseDomain(" universe.example.com")},
			},
			wantErrSubstr: "invalid universe domain",
		},
		{
			name:              "blank env universe domain",
			envUniverseDomain: "   ",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "newline in env universe domain",
			envUniverseDomain: "universe\nexample.com",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with scheme",
			envUniverseDomain: "https://universe.example.com",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with port",
			envUniverseDomain: "universe.example.com:443",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with path",
			envUniverseDomain: "universe.example.com/path",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with userinfo",
			envUniverseDomain: "user@universe.example.com",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with trailing dot",
			envUniverseDomain: "googleapis.com.",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with leading dot",
			envUniverseDomain: ".example.com",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with empty label",
			envUniverseDomain: "universe..example.com",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with leading hyphen label",
			envUniverseDomain: "-bad.example.com",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with trailing hyphen label",
			envUniverseDomain: "bad-.example.com",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain with underscore",
			envUniverseDomain: "bad_label.example.com",
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "universe domain label exceeds 63 characters",
			envUniverseDomain: longLabel,
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "prefixed spanner host exceeds 253 characters",
			envUniverseDomain: domainExceedingHostLimit,
			wantErrSubstr:     "invalid universe domain",
		},
		{
			name:              "custom universe rejects mtls endpoint always",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "always",
			wantErrSubstr:     "mTLS is not supported",
		},
		{
			name:              "cloud with explicit endpoint still rejects non-default universe mtls",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "always",
			opts:              Options{SpannerEndpoint: "spanner.universe.example.com:443"},
			wantErrSubstr:     "mTLS is not supported",
		},
		{
			name:              "uppercase GOOGLEAPIS.COM treated as non-default universe for mtls rejection",
			envUniverseDomain: "GOOGLEAPIS.COM",
			envMTLSEndpoint:   "always",
			wantErrSubstr:     "mTLS is not supported",
		},
		{
			name:              "custom universe rejects mtls endpoint always uppercase",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "ALWAYS",
			wantErrSubstr:     "mTLS is not supported",
		},
		{
			name:          "custom universe option rejects legacy mtls always",
			envLegacyMTLS: "always",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithUniverseDomain("universe.example.com"),
				},
			},
			wantErrSubstr: "mTLS is not supported",
		},
		{
			name:              "custom universe rejects legacy mtls always uppercase",
			envUniverseDomain: "universe.example.com",
			envLegacyMTLS:     "ALWAYS",
			wantErrSubstr:     "mTLS is not supported",
		},
		{
			name:              "custom universe rejects client certificate env even when mtls mode is never",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "never",
			envUseClientCert:  "true",
			wantErrSubstr:     useClientCertEnvVar,
		},
		{
			name:              "custom universe rejects s2a env",
			envUniverseDomain: "universe.example.com",
			envUseS2A:         "true",
			wantErrSubstr:     useS2AEnvVar,
		},
		{
			name:              "omni without explicit endpoint still rejects non-default universe mtls",
			envUniverseDomain: "universe.example.com",
			envMTLSEndpoint:   "always",
			opts: Options{
				InstanceType: Omni,
			},
			wantErrSubstr: "mTLS is not supported",
		},
		{
			name:              "custom universe rejects client cert source option via DialSettings validation",
			envUniverseDomain: "universe.example.com",
			opts: Options{
				GoogleApiOpts: []option.ClientOption{
					option.WithClientCertSource(stubClientCertSource()),
				},
			},
			wantErrSubstr: "WithClientCertSource",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			clearRoutingEnv(t)
			t.Setenv(testUniverseDomainEnvVar, test.envUniverseDomain)
			t.Setenv(useMTLSEndpointEnvVar, test.envMTLSEndpoint)
			t.Setenv(legacyUseMTLSEnvVar, test.envLegacyMTLS)
			if test.envUseClientCert != "" {
				t.Setenv(useClientCertEnvVar, test.envUseClientCert)
			}
			t.Setenv(useS2AEnvVar, test.envUseS2A)

			_, err := newAdapterClient(t.Context(), test.opts)
			if err == nil {
				t.Fatalf("newAdapterClient() expected error containing %q, got nil", test.wantErrSubstr)
			}
			if !strings.Contains(err.Error(), test.wantErrSubstr) {
				t.Fatalf("error message mismatch:\n Want substring: %q\n            Got: %q", test.wantErrSubstr, err.Error())
			}
		})
	}
}

func TestGetAllClientOptsDoesNotMutateCallerSlice(t *testing.T) {
	clearRoutingEnv(t)

	sentinel := option.WithUserAgent("sentinel")
	backing := make([]option.ClientOption, 1, 8)
	backing[0] = option.WithUniverseDomain("universe.example.com")
	backing = backing[:2]
	backing[1] = sentinel
	callerOpts := backing[:1]

	if _, err := getAllClientOpts(Options{GoogleApiOpts: callerOpts}); err != nil {
		t.Fatalf("getAllClientOpts() unexpected error: %v", err)
	}
	w, g := sentinel, backing[1]
	if w != g {
		t.Fatalf("caller slice backing array was mutated:\n Want: %v\n  Got: %v", w, g)
	}
}

func TestGetAllClientOptsClearsDefaultMTLSEndpoint(t *testing.T) {
	clearRoutingEnv(t)

	clientOpts, err := getAllClientOpts(Options{
		GoogleApiOpts: []option.ClientOption{
			option.WithUniverseDomain("universe.example.com"),
			option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		},
	})
	if err != nil {
		t.Fatalf("getAllClientOpts() unexpected error: %v", err)
	}

	// Simulate GOOGLE_API_USE_MTLS_ENDPOINT turning on after option assembly to
	// verify the generated googleapis.com mTLS default endpoint was cleared to
	// "" (which gRPC rejects instead of dialing spanner.mtls.googleapis.com:443).
	t.Setenv(useMTLSEndpointEnvVar, "always")
	client, err := vkit.NewClient(t.Context(), clientOpts...)
	if err == nil {
		target := client.Connection().Target()
		closeErr := client.Close()
		t.Fatalf("vkit.NewClient() expected empty-target error, got target %q (close err: %v)", target, closeErr)
	}
	wantSubstr := "received empty target"
	if !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("vkit.NewClient() error mismatch:\n Want substring: %q\n            Got: %q", wantSubstr, err.Error())
	}
}

func TestGetAllClientOptsDirectAccessEnv(t *testing.T) {
	tests := []struct {
		name           string
		envValue       string
		wantDirectPath bool
	}{
		{
			name:           "unset leaves DirectPath disabled",
			envValue:       "",
			wantDirectPath: false,
		},
		{
			name:           "true enables DirectPath and DirectPath xDS",
			envValue:       "true",
			wantDirectPath: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			clearRoutingEnv(t)
			t.Setenv(testEnableDirectAccessEnvVar, test.envValue)

			clientOpts, err := getAllClientOpts(Options{})
			if err != nil {
				t.Fatalf("getAllClientOpts() unexpected error: %v", err)
			}
			optResolver, err := internaloption.NewUnsafeResolver(clientOpts...)
			if err != nil {
				t.Fatalf("internaloption.NewUnsafeResolver() unexpected error: %v", err)
			}
			if w, g := test.wantDirectPath, optResolver.ResolvedEnableDirectPath(); w != g {
				t.Fatalf("ResolvedEnableDirectPath() mismatch:\n Want: %v\n  Got: %v", w, g)
			}
			if w, g := test.wantDirectPath, optResolver.ResolvedEnableDirectPathXds(); w != g {
				t.Fatalf("ResolvedEnableDirectPathXds() mismatch:\n Want: %v\n  Got: %v", w, g)
			}
		})
	}
}

type pipeAddr string

func (a pipeAddr) Network() string { return "pipe" }
func (a pipeAddr) String() string  { return string(a) }

type pipeListener struct {
	acceptCh  chan net.Conn
	closed    chan struct{}
	closeOnce sync.Once

	mu          sync.Mutex
	dialedAddrs []string
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		acceptCh: make(chan net.Conn),
		closed:   make(chan struct{}),
	}
}

func (l *pipeListener) dial(ctx context.Context, addr string) (net.Conn, error) {
	l.mu.Lock()
	l.dialedAddrs = append(l.dialedAddrs, addr)
	l.mu.Unlock()

	clientConn, serverConn := net.Pipe()
	select {
	case l.acceptCh <- serverConn:
		return clientConn, nil
	case <-l.closed:
		return nil, errors.Join(net.ErrClosed, clientConn.Close(), serverConn.Close())
	case <-ctx.Done():
		return nil, errors.Join(ctx.Err(), clientConn.Close(), serverConn.Close())
	}
}

func (l *pipeListener) lastDialedAddr() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.dialedAddrs) == 0 {
		return ""
	}
	return l.dialedAddrs[len(l.dialedAddrs)-1]
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.acceptCh:
		return conn, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.closeOnce.Do(func() {
		close(l.closed)
	})
	return nil
}

func (l *pipeListener) Addr() net.Addr {
	return pipeAddr("in-memory-pipe")
}

type passthroughDNSResolverBuilder struct{}

func (passthroughDNSResolverBuilder) Build(
	target resolver.Target,
	cc resolver.ClientConn,
	_ resolver.BuildOptions,
) (resolver.Resolver, error) {
	err := cc.UpdateState(resolver.State{
		Addresses: []resolver.Address{{Addr: target.Endpoint()}},
	})
	return noopResolver{}, err
}

func (passthroughDNSResolverBuilder) Scheme() string { return "dns" }

type noopResolver struct{}

func (noopResolver) ResolveNow(resolver.ResolveNowOptions) {}
func (noopResolver) Close()                                {}

type recordingAdapterServer struct {
	adapterpb.UnimplementedAdapterServer
	calls      atomic.Int32
	mu         sync.Mutex
	authHeader string
}

func (s *recordingAdapterServer) CreateSession(
	ctx context.Context,
	req *adapterpb.CreateSessionRequest,
) (*adapterpb.Session, error) {
	s.calls.Add(1)
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		values := md.Get("authorization")
		if len(values) > 0 {
			s.mu.Lock()
			s.authHeader = values[0]
			s.mu.Unlock()
		}
	}
	return &adapterpb.Session{Name: req.GetParent() + "/sessions/test-session"}, nil
}

func newTestTLSCredentials(t *testing.T, dnsNames ...string) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey() failed: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: dnsNames[0]},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              dnsNames,
	}
	derBytes, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	if err != nil {
		t.Fatalf("x509.CreateCertificate() failed: %v", err)
	}
	certPool := x509.NewCertPool()
	parsedCert, err := x509.ParseCertificate(derBytes)
	if err != nil {
		t.Fatalf("x509.ParseCertificate() failed: %v", err)
	}
	certPool.AddCert(parsedCert)
	serverCert := tls.Certificate{
		Certificate: [][]byte{derBytes},
		PrivateKey:  privateKey,
	}
	return serverCert, certPool
}

func newTestServiceAccountJSON(t *testing.T, privateKeyPEM, universeDomain string) []byte {
	t.Helper()

	payload := map[string]string{
		"type":            "service_account",
		"project_id":      "test-project",
		"private_key_id":  "test-key-id",
		"private_key":     privateKeyPEM,
		"client_email":    "test@test-project.iam.gserviceaccount.com",
		"client_id":       "1234567890",
		"token_uri":       "https://oauth2.googleapis.com/token",
		"universe_domain": universeDomain,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("json.Marshal() failed: %v", err)
	}
	return encoded
}

func newTestPrivateKeyPEM(t *testing.T) string {
	t.Helper()

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey() failed: %v", err)
	}
	encoded, err := x509.MarshalPKCS8PrivateKey(rsaKey)
	if err != nil {
		t.Fatalf("x509.MarshalPKCS8PrivateKey() failed: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: encoded,
	}))
}

func startRecordingAdapterServer(t *testing.T, serverCert tls.Certificate) (*pipeListener, *recordingAdapterServer) {
	t.Helper()

	listener := newPipeListener()
	recorder := &recordingAdapterServer{}
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCert},
	})))
	adapterpb.RegisterAdapterServer(grpcServer, recorder)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- grpcServer.Serve(listener)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		if serveErr := <-serveDone; serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) && !errors.Is(serveErr, net.ErrClosed) {
			t.Errorf("grpcServer.Serve() failed: %v", serveErr)
		}
	})
	return listener, recorder
}

type universeEndToEndFixture struct {
	privateKeyPEM string
	serverCert    tls.Certificate
	certPool      *x509.CertPool
}

type createSessionResult struct {
	dialedAddr string
	callCount  int32
	authHeader string
}

func newUniverseEndToEndFixture(t *testing.T) universeEndToEndFixture {
	t.Helper()

	serverCert, certPool := newTestTLSCredentials(
		t,
		"spanner.googleapis.com",
		"spanner.universe.example.com",
	)
	return universeEndToEndFixture{
		privateKeyPEM: newTestPrivateKeyPEM(t),
		serverCert:    serverCert,
		certPool:      certPool,
	}
}

func (fixture universeEndToEndFixture) runCreateSession(
	t *testing.T,
	envUniverseDomain string,
	optUniverseDomain *string,
	credUniverse string,
) (createSessionResult, error) {
	t.Helper()

	clearRoutingEnv(t)
	t.Setenv(testUniverseDomainEnvVar, envUniverseDomain)

	listener, recorder := startRecordingAdapterServer(t, fixture.serverCert)
	credJSON := newTestServiceAccountJSON(t, fixture.privateKeyPEM, credUniverse)
	apiOpts := []option.ClientOption{
		option.WithAuthCredentialsJSON(option.ServiceAccount, credJSON),
		option.WithGRPCDialOption(grpc.WithResolvers(passthroughDNSResolverBuilder{})),
		option.WithGRPCDialOption(grpc.WithContextDialer(listener.dial)),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: fixture.certPool,
		}))),
	}
	if optUniverseDomain != nil {
		apiOpts = append(apiOpts, option.WithUniverseDomain(*optUniverseDomain))
	}

	opts := Options{
		DatabaseUri:     "projects/test-project/instances/test-instance/databases/test-db",
		NumGrpcChannels: 1,
		GoogleApiOpts:   apiOpts,
	}
	client, err := newAdapterClient(t.Context(), opts)
	if err != nil {
		t.Fatalf("newAdapterClient() unexpected error: %v", err)
	}
	t.Cleanup(func() {
		closeAdapterClient(t, client)
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	err = client.createSession(ctx, opts)
	recorder.mu.Lock()
	authHeader := recorder.authHeader
	recorder.mu.Unlock()
	return createSessionResult{
		dialedAddr: listener.lastDialedAddr(),
		callCount:  recorder.calls.Load(),
		authHeader: authHeader,
	}, err
}

func TestCreateSessionUniverseDomainEndToEndSuccess(t *testing.T) {
	fixture := newUniverseEndToEndFixture(t)
	emptyUniverse := ""
	customUniverse := "universe.example.com"

	tests := []struct {
		name              string
		envUniverseDomain string
		optUniverseDomain *string
		credUniverse      string
		wantDialAddr      string
	}{
		{
			name:              "matching custom universe from environment dials custom host with bearer token",
			envUniverseDomain: customUniverse,
			credUniverse:      customUniverse,
			wantDialAddr:      "spanner.universe.example.com:443",
		},
		{
			name:              "empty WithUniverseDomain falls back to custom environment host without leaking to googleapis.com",
			envUniverseDomain: customUniverse,
			optUniverseDomain: &emptyUniverse,
			credUniverse:      customUniverse,
			wantDialAddr:      "spanner.universe.example.com:443",
		},
		{
			name:              "matching custom universe from client option dials custom host with bearer token",
			optUniverseDomain: &customUniverse,
			credUniverse:      customUniverse,
			wantDialAddr:      "spanner.universe.example.com:443",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := fixture.runCreateSession(
				t,
				test.envUniverseDomain,
				test.optUniverseDomain,
				test.credUniverse,
			)
			if err != nil {
				t.Fatalf("createSession() unexpected error: %v", err)
			}
			if w, g := test.wantDialAddr, result.dialedAddr; w != g {
				t.Fatalf("dialed address mismatch:\n Want: %v\n  Got: %v", w, g)
			}
			if w, g := int32(1), result.callCount; w != g {
				t.Fatalf("CreateSession call count mismatch:\n Want: %v\n  Got: %v", w, g)
			}
			if !strings.HasPrefix(result.authHeader, "Bearer ") {
				t.Fatalf("authorization header mismatch:\n Want prefix: %q\n         Got: %q", "Bearer ", result.authHeader)
			}
		})
	}
}

func TestCreateSessionUniverseDomainEndToEndMismatch(t *testing.T) {
	fixture := newUniverseEndToEndFixture(t)
	customUniverse := "universe.example.com"
	const wantErrSubstr = "does not match the universe domain"

	tests := []struct {
		name              string
		envUniverseDomain string
		optUniverseDomain *string
		credUniverse      string
	}{
		{
			name:              "default credentials rejected when environment specifies custom universe",
			envUniverseDomain: customUniverse,
			credUniverse:      "googleapis.com",
		},
		{
			name:         "custom universe credentials rejected for default universe",
			credUniverse: customUniverse,
		},
		{
			name:              "uppercase GOOGLEAPIS.COM rejects googleapis.com credentials",
			envUniverseDomain: "GOOGLEAPIS.COM",
			credUniverse:      "googleapis.com",
		},
		{
			name:              "mismatched credentials rejected when client option specifies custom universe",
			optUniverseDomain: &customUniverse,
			credUniverse:      "other.example.com",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := fixture.runCreateSession(
				t,
				test.envUniverseDomain,
				test.optUniverseDomain,
				test.credUniverse,
			)
			if err == nil {
				t.Fatalf("createSession() expected error containing %q, got nil", wantErrSubstr)
			}
			if !strings.Contains(err.Error(), wantErrSubstr) {
				t.Fatalf("error message mismatch:\n Want substring: %q\n            Got: %q", wantErrSubstr, err.Error())
			}
			if w, g := int32(0), result.callCount; w != g {
				t.Fatalf("unexpected CreateSession RPC sent despite universe mismatch:\n Want: %v\n  Got: %v", w, g)
			}
		})
	}
}
