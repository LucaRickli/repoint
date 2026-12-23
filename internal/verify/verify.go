// Package verify checks cosign signatures on ImagePatch targets; it is the only code that talks to a registry.
package verify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"sync"
	"sync/atomic"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/sigstore/cosign/v3/pkg/cosign"
	"github.com/sigstore/cosign/v3/pkg/oci"
	ociremote "github.com/sigstore/cosign/v3/pkg/oci/remote"
	"github.com/sigstore/cosign/v3/pkg/types"
	"github.com/sigstore/protobuf-specs/gen/pb-go/dsse"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/tuf"
	"github.com/sigstore/sigstore/pkg/cryptoutils"
	"github.com/sigstore/sigstore/pkg/signature"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

const (
	maxRequests = 200 // per cosign call; a real image takes about 15
	// Per cosign call, after HTTP decompression; a real image takes at most about 63KB. cosign keeps a .sig layer's bundle
	// annotation parsed into interface{} values at about 45 times its size, so 4MiB would already cost about 180MiB.
	maxBodyBytes = 1 << 20
)

// transport is ggcr's with response headers capped: the body budget does not see them, and Go allows 10MB per response.
var transport = func() *http.Transport {
	t := remote.DefaultTransport.(*http.Transport).Clone()
	t.MaxResponseHeaderBytes = 64 << 10
	return t
}()

// Real signatures and bundles take a few KiB, and at cosign's default of 128MiB one of them can use up the operator's memory.
func init() { os.Setenv("COSIGN_MAX_ATTACHMENT_SIZE", "32KiB") }

// Image returns nil when signer has signed target, which must be pinned by digest, in either cosign storage format.
func Image(ctx context.Context, target string, signer v1alpha1.TrustedSignerSpec) error {
	ref, err := name.NewDigest(target)
	if err != nil {
		return err
	}
	// Remote options replace cosign's defaults, keychain included; without WithContext registry calls ignore ctx.
	// Each call gets its own budget, or the bundle path could use up the legacy path's.
	regOpts := func() []ociremote.Option {
		return []ociremote.Option{ociremote.WithRemoteOptions(
			remote.WithContext(ctx), remote.WithAuthFromKeychain(authn.DefaultKeychain), remote.WithTransport(&budget{}),
			remote.WithRetryBackoff(remote.Backoff{Steps: 1}), // retry sleeps ignore ctx, and a failed verification is retried in a minute anyway
		)}
	}
	co := &cosign.CheckOpts{}
	switch k := signer.Keyless; {
	case signer.Key != "" && k == nil:
		pub, err := cryptoutils.UnmarshalPEMToPublicKey([]byte(signer.Key)) // not cosign's pkg/signature, which links KMS and PKCS11
		if err != nil {
			return fmt.Errorf("parsing key: %w", err)
		}
		if co.SigVerifier, err = signature.LoadDefaultVerifier(pub); err != nil {
			return fmt.Errorf("parsing key: %w", err)
		}
		co.IgnoreTlog = true // as policy-controller does: a key signature needs no transparency log entry
	case signer.Key == "" && k != nil && k.Issuer != "" && (k.Subject != "") != (k.SubjectRegExp != ""):
		id := cosign.Identity{Issuer: k.Issuer, Subject: k.Subject}
		if k.SubjectRegExp != "" {
			if id.SubjectRegExp, err = anchored(k.SubjectRegExp); err != nil {
				return fmt.Errorf("subjectRegExp: %w", err)
			}
		}
		co.Identities = []cosign.Identity{id}
		if co.TrustedMaterial, err = trustedRoot(ctx); err != nil {
			return fmt.Errorf("sigstore trusted root: %w", err)
		}
	default:
		// The legacy path reads an empty issuer or subject as "any", so the CRD validation is not the only guard.
		return errors.New("signer must set key alone, or keyless with an issuer and exactly one of subject and subjectRegExp")
	}

	bco := *co
	bco.RegistryClientOpts = regOpts()
	bco.NewBundleFormat = true
	bco.ClaimVerifier = cosign.IntotoSubjectClaimVerifier // nil by default
	atts, _, berr := cosign.VerifyImageAttestations(ctx, ref, &bco)
	if berr == nil && !signs(atts) {
		berr = errors.New("verified bundles hold attestations, not signatures")
	}
	if berr == nil {
		return nil
	}
	lco := *co
	lco.RegistryClientOpts = regOpts()
	lco.ClaimVerifier = cosign.SimpleClaimVerifier // nil by default, and then a .sig copied from another digest verifies
	if _, _, err := cosign.VerifyImageSignatures(ctx, ref, &lco); err != nil {
		return fmt.Errorf("bundle: %v; legacy: %w", berr, err)
	}
	return nil
}

// budget bounds one cosign call: the target picks the registry, and cosign keeps every referrer it can parse.
type budget struct{ requests, bytes atomic.Int64 } // the legacy path reads layers concurrently

func (b *budget) RoundTrip(r *http.Request) (*http.Response, error) {
	if b.requests.Add(1) > maxRequests {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, fmt.Errorf("more than %d registry requests", maxRequests)
	}
	resp, err := transport.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		// Errors end up in the ImagePatch status, and the URL may be any internal one; the status code is enough.
		resp.Body.Close()
		resp.Body, resp.ContentLength = http.NoBody, 0
		return resp, nil
	}
	resp.Body = &budgetBody{resp.Body, b}
	return resp, nil
}

type budgetBody struct {
	io.ReadCloser
	b *budget
}

func (r *budgetBody) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if r.b.bytes.Add(int64(n)) > maxBodyBytes {
		return n, fmt.Errorf("registry responses exceed %d bytes", maxBodyBytes)
	}
	return n, err
}

// signs reports whether one of the verified bundles is a signature: any attestation by the signer (SBOM, provenance) verifies too.
func signs(atts []oci.Signature) bool {
	for _, a := range atts {
		p, err := a.Payload()
		if err != nil {
			continue
		}
		var env dsse.Envelope
		var st struct {
			PredicateType string `json:"predicateType"`
		}
		if json.Unmarshal(p, &env) == nil && json.Unmarshal(env.Payload, &st) == nil && st.PredicateType == types.CosignSignPredicateType {
			return true
		}
	}
	return false
}

// anchored makes re match whole identities, as cosign does not; the raw re compiles first, since `x)|(.*` only compiles once wrapped.
func anchored(re string) (string, error) {
	if _, err := regexp.Compile(re); err != nil {
		return "", err
	}
	re = "^(?:" + re + ")$"
	_, err := regexp.Compile(re) // a trailing \Q quotes the closing parenthesis
	return re, err
}

// rootFetch is one fetch of the Sigstore trusted root; done closes when it ends.
type rootFetch struct {
	done chan struct{}
	tr   root.TrustedMaterial
	err  error
}

var (
	rootMu sync.Mutex
	fetch  *rootFetch // the running or successful fetch
)

// trustedRoot returns the public Sigstore trusted root, fetched over TUF once per process into memory and refreshed every 24h.
// The fetch takes no context and can block for a minute, so callers wait only as long as ctx allows; a failure is not kept.
func trustedRoot(ctx context.Context) (root.TrustedMaterial, error) {
	rootMu.Lock()
	f := fetch
	if f == nil {
		f = &rootFetch{done: make(chan struct{})}
		fetch = f
		go func() {
			// No WithContext: its context would stop the refresh. No local cache: the root filesystem is read-only.
			f.tr, f.err = root.NewLiveTrustedRoot(tuf.DefaultOptions().WithDisableLocalCache())
			if f.err != nil {
				rootMu.Lock()
				if fetch == f {
					fetch = nil
				}
				rootMu.Unlock()
			}
			close(f.done)
		}()
	}
	rootMu.Unlock()
	select {
	case <-f.done:
		return f.tr, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
