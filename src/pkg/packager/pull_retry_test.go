// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: 2021-Present The Zarf Authors

package packager

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zarf-dev/zarf/src/pkg/oci"
	"github.com/zarf-dev/zarf/src/pkg/packager/filters"
	"github.com/zarf-dev/zarf/src/pkg/packager/layout"
	"github.com/zarf-dev/zarf/src/pkg/zoci"
	"github.com/zarf-dev/zarf/src/test/testutil"
	"oras.land/oras-go/v2/registry"
)

func TestPullHTTPRetries(t *testing.T) {
	t.Parallel()

	packagePath := filepath.Join("testdata", "load-package", "compressed", "zarf-package-test-amd64-0.0.1.tar.zst")
	const shasum = "f9b15b1bc0f760a87bad68196b339a8ce8330e3a0241191a826a8962a88061f1"

	tests := []struct {
		name        string
		failures    int32
		retries     int
		expectedErr string
	}{
		{
			name:     "succeeds after transient failures",
			failures: 2,
			retries:  3,
		},
		{
			name:        "fails when retries are exhausted",
			failures:    2,
			retries:     2,
			expectedErr: "503 Service Unavailable",
		},
		{
			name:        "single attempt by default",
			failures:    1,
			expectedErr: "503 Service Unavailable",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := testutil.TestContext(t)

			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
				if requests.Add(1) <= tt.failures {
					rw.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				file, err := os.Open(packagePath)
				if err != nil {
					rw.WriteHeader(http.StatusInternalServerError)
					return
				}
				defer file.Close() //nolint:errcheck // best-effort cleanup in test handler
				//nolint:errcheck // ignore
				io.Copy(rw, file)
			}))
			t.Cleanup(srv.Close)

			_, err := Pull(ctx, srv.URL, t.TempDir(), PullOptions{
				SHASum:       shasum,
				Architecture: "amd64",
				Retries:      tt.retries,
			})
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.failures+1, requests.Load())
		})
	}
}

func TestPullOCIRetries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		retries   int
		expectErr bool
	}{
		{
			name:    "succeeds after an interrupted layer download",
			retries: 2,
		},
		{
			name:      "fails with a single attempt",
			retries:   1,
			expectErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := testutil.TestContext(t)
			registryRef := createRegistry(ctx, t)

			tarPath := filepath.Join("testdata", "load-package", "compressed", "zarf-package-test-amd64-0.0.1.tar.zst")
			pkgLayout, err := layout.LoadFromTar(ctx, tarPath, layout.PackageLayoutOptions{Filter: filters.Empty()})
			require.NoError(t, err)
			packageRef, err := PublishPackage(ctx, pkgLayout, registryRef, PublishPackageOptions{
				RemoteOptions: defaultTestRemoteOptions(),
			})
			require.NoError(t, err)

			// Pick a component layer, it is only downloaded during the layer pull and not while reading metadata.
			remote, err := zoci.NewRemote(ctx, packageRef.String(), oci.PlatformForArch("amd64"), zoci.RemoteClientOptions{
				RemoteOptions: defaultTestRemoteOptions(),
			})
			require.NoError(t, err)
			root, err := remote.FetchRoot(ctx)
			require.NoError(t, err)
			var interruptedDigest string
			for _, l := range root.Layers {
				if strings.HasPrefix(l.Annotations["org.opencontainers.image.title"], "components/") && l.Size > 1 {
					interruptedDigest = l.Digest.String()
					break
				}
			}
			require.NotEmpty(t, interruptedDigest, "test package should contain a component layer")

			proxyHost := interruptingProxy(t, registryRef.Registry, interruptedDigest)
			proxyRef := registry.Reference{
				Registry:   proxyHost,
				Repository: packageRef.Repository,
				Reference:  packageRef.Reference,
			}

			pulled, err := pullOCI(ctx, pullOCIOptions{
				Source:       proxyRef.String(),
				Architecture: "amd64",
				Filter:       filters.Empty(),
				Retries:      tt.retries,
				RemoteClientOptions: zoci.RemoteClientOptions{
					CachePath:     t.TempDir(),
					RemoteOptions: defaultTestRemoteOptions(),
				},
			})
			if tt.expectErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NoError(t, pulled.Cleanup())
		})
	}
}

// interruptingProxy forwards requests to the registry, but cuts the first download of the given blob in half
// and drops the connection, the same way a spotty network would.
func interruptingProxy(t *testing.T, registryHost, digest string) string {
	t.Helper()
	target, err := url.Parse("http://" + registryHost)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(target)

	var interrupted atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || !strings.HasSuffix(req.URL.Path, "/blobs/"+digest) || !interrupted.CompareAndSwap(false, true) {
			proxy.ServeHTTP(rw, req)
			return
		}
		outReq := req.Clone(req.Context())
		outReq.RequestURI = ""
		outReq.URL.Scheme = target.Scheme
		outReq.URL.Host = target.Host
		resp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			rw.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close() //nolint:errcheck // best-effort cleanup in test handler
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			rw.WriteHeader(http.StatusBadGateway)
			return
		}
		rw.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		rw.Header().Set("Content-Length", strconv.Itoa(len(body)))
		rw.WriteHeader(resp.StatusCode)
		//nolint:errcheck // the connection is dropped on purpose below
		rw.Write(body[:len(body)/2])
		if f, ok := rw.(http.Flusher); ok {
			f.Flush()
		}
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}
