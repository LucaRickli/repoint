package verify

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/sigstore/cosign/v3/cmd/cosign/cli/options"
	clisign "github.com/sigstore/cosign/v3/cmd/cosign/cli/sign"
	"github.com/sigstore/cosign/v3/pkg/cosign"
	cbundle "github.com/sigstore/cosign/v3/pkg/cosign/bundle"
	ociremote "github.com/sigstore/cosign/v3/pkg/oci/remote"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/sign"

	"github.com/lucarickli/repoint/api/v1alpha1"
)

const (
	googleIssuer = "https://accounts.google.com"
	// pause:3.10 index, signed in the legacy .sig layout.
	pauseTarget = "registry.k8s.io/pause@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a"
	pauseID     = "krel-trust@k8s-releng-prod.iam.gserviceaccount.com"
	// cosign v3.1.7 release index, signed as a Sigstore bundle referrer.
	cosignTarget = "ghcr.io/sigstore/cosign/cosign@sha256:14c59b6bf8c81a92558aef3628978860e0ca4997797cff8d1bb363d61266134d"
	cosignID     = "keyless@projectsigstore.iam.gserviceaccount.com"
	zeroDigest   = "@sha256:0000000000000000000000000000000000000000000000000000000000000000"
)

// hermetic is an in-process registry and a cosign key pair.
type hermetic struct {
	host    string
	pub     string
	keyPath string
}

var pass cosign.PassFunc = func(bool) ([]byte, error) { return []byte("test"), nil }

func newHermetic(t *testing.T, referrersAPI bool) *hermetic {
	t.Helper()
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0)), registry.WithReferrersSupport(referrersAPI)))
	t.Cleanup(srv.Close)
	keys, err := cosign.GenerateKeyPair(pass)
	if err != nil {
		t.Fatal(err)
	}
	h := &hermetic{host: strings.TrimPrefix(srv.URL, "http://"), pub: string(keys.PublicBytes), keyPath: filepath.Join(t.TempDir(), "cosign.key")}
	if err := os.WriteFile(h.keyPath, keys.PrivateBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *hermetic) push(t *testing.T, repo string) name.Digest {
	t.Helper()
	img, err := random.Image(512, 1)
	if err != nil {
		t.Fatal(err)
	}
	d, err := img.Digest()
	if err != nil {
		t.Fatal(err)
	}
	ref, err := name.NewDigest(h.host + "/" + repo + "@" + d.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, img, remote.WithAuthFromKeychain(authn.DefaultKeychain)); err != nil {
		t.Fatal(err)
	}
	return ref
}

// sign is `cosign sign --key cosign.key --tlog-upload=false --new-bundle-format=<newBundle>`.
func (h *hermetic) sign(t *testing.T, d name.Digest, newBundle bool) {
	t.Helper()
	ko := options.KeyOpts{KeyRef: h.keyPath, PassFunc: pass, SkipConfirmation: true}
	so := options.SignOptions{
		Upload: true, TlogUpload: false, NewBundleFormat: newBundle, SkipConfirmation: true,
		Registry: options.RegistryOptions{AllowHTTPRegistry: true},
	}
	if err := clisign.SignCmd(t.Context(), &options.RootOptions{Timeout: 30 * time.Second}, ko, so, []string{d.String()}); err != nil {
		t.Fatal(err)
	}
}

func otherKey(t *testing.T) string {
	t.Helper()
	keys, err := cosign.GenerateKeyPair(pass)
	if err != nil {
		t.Fatal(err)
	}
	return string(keys.PublicBytes)
}

func TestKey(t *testing.T) {
	for _, referrersAPI := range []bool{false, true} {
		t.Run(map[bool]string{false: "fallback tag", true: "referrers API"}[referrersAPI], func(t *testing.T) {
			h := newHermetic(t, referrersAPI)
			legacy, legacyOther := h.push(t, "legacy"), h.push(t, "legacy")
			bundle, bundleOther := h.push(t, "bundle"), h.push(t, "bundle")
			unsigned := h.push(t, "unsigned")
			h.sign(t, legacy, false)
			h.sign(t, bundle, true)

			// The legacy signature, copied to another digest's tag.
			sigTag := func(d name.Digest) string {
				return d.Context().String() + ":" + strings.Replace(d.DigestStr(), ":", "-", 1) + ".sig"
			}
			if err := crane.Copy(sigTag(legacy), sigTag(legacyOther)); err != nil {
				t.Fatal(err)
			}
			// The bundle, attached as a referrer of another digest.
			idx, err := remote.Referrers(bundle)
			if err != nil {
				t.Fatal(err)
			}
			im, err := idx.IndexManifest()
			if err != nil || len(im.Manifests) != 1 {
				t.Fatalf("referrers %v, %v", im, err)
			}
			img, err := remote.Image(bundle.Context().Digest(im.Manifests[0].Digest.String()))
			if err != nil {
				t.Fatal(err)
			}
			layers, err := img.Layers()
			if err != nil {
				t.Fatal(err)
			}
			rc, err := layers[0].Uncompressed()
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(rc)
			if err != nil {
				t.Fatal(err)
			}
			if err := ociremote.WriteAttestationNewBundleFormat(bundleOther, b, "https://sigstore.dev/cosign/sign/v1"); err != nil {
				t.Fatal(err)
			}

			right, wrong := v1alpha1.TrustedSignerSpec{Key: h.pub}, v1alpha1.TrustedSignerSpec{Key: otherKey(t)}
			for _, c := range []struct {
				name    string
				target  name.Digest
				signer  v1alpha1.TrustedSignerSpec
				wantErr string // "" when it must verify
			}{
				{"legacy, right key", legacy, right, ""},
				{"bundle, right key", bundle, right, ""},
				{"legacy, other key", legacy, wrong, "invalid signature"},
				{"bundle, other key", bundle, wrong, "could not verify envelope"},
				{"unsigned", unsigned, right, "no signatures found"},
				{"legacy signature copied to another digest", legacyOther, right, "invalid or missing digest in claim"},
				{"bundle re-pointed at another digest", bundleOther, right, "digest"},
			} {
				t.Run(c.name, func(t *testing.T) {
					err := Image(t.Context(), c.target.String(), c.signer)
					if (c.wantErr == "" && err != nil) || (c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr))) {
						t.Fatalf("got %v, want %q", err, c.wantErr)
					}
				})
			}
		})
	}
}

// Any attestation verifies on the bundle path; one that is not a cosign signature must not count.
func TestKeyAttestationIsNoSignature(t *testing.T) {
	h := newHermetic(t, false)
	img := h.push(t, "attested")
	kp, err := sign.NewEphemeralKeypair(nil)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := kp.GetPublicKeyPem()
	if err != nil {
		t.Fatal(err)
	}
	stmt := `{"_type":"https://in-toto.io/Statement/v1","subject":[{"digest":{"sha256":"` + strings.TrimPrefix(img.DigestStr(), "sha256:") +
		`"}}],"predicateType":"https://slsa.dev/provenance/v1","predicate":{}}`
	sc, err := root.NewSigningConfig(root.SigningConfigMediaType02, nil, nil, nil, root.ServiceConfiguration{}, nil, root.ServiceConfiguration{})
	if err != nil {
		t.Fatal(err)
	}
	b, err := cbundle.SignData(t.Context(), &sign.DSSEData{Data: []byte(stmt), PayloadType: "application/vnd.in-toto+json"}, kp, "", nil, nil, sc, nil, cbundle.SignOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := ociremote.WriteAttestationNewBundleFormat(img, b, "https://slsa.dev/provenance/v1"); err != nil {
		t.Fatal(err)
	}
	if err := Image(t.Context(), img.String(), v1alpha1.TrustedSignerSpec{Key: pub}); err == nil || !strings.Contains(err.Error(), "not signatures") {
		t.Fatalf("got %v, want the attestation refused", err)
	}
}

// A malformed signer is refused before any registry call; on the legacy path an empty identity would match anyone.
func TestSignerShape(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { t.Errorf("registry called: %s", r.URL) }))
	defer srv.Close()
	target := strings.TrimPrefix(srv.URL, "http://") + "/x" + zeroDigest
	for n, s := range map[string]v1alpha1.TrustedSignerSpec{
		"empty":                     {},
		"key and keyless":           {Key: "x", Keyless: &v1alpha1.Keyless{Issuer: googleIssuer, Subject: pauseID}},
		"key not PEM":               {Key: "x"},
		"keyless without issuer":    {Keyless: &v1alpha1.Keyless{Subject: pauseID}},
		"keyless without subject":   {Keyless: &v1alpha1.Keyless{Issuer: googleIssuer}},
		"subject and subjectRegExp": {Keyless: &v1alpha1.Keyless{Issuer: googleIssuer, Subject: pauseID, SubjectRegExp: ".*"}},
		"regexp escaping its group": {Keyless: &v1alpha1.Keyless{Issuer: googleIssuer, SubjectRegExp: `x)|(.*`}},
	} {
		t.Run(n, func(t *testing.T) {
			if err := Image(t.Context(), target, s); err == nil {
				t.Fatal("verified")
			}
		})
	}
}

func TestAnchored(t *testing.T) {
	for _, c := range []struct {
		re, id string
		match  bool
	}{
		{`.*@k8s-releng-prod\.iam\.gserviceaccount\.com`, pauseID, true},
		{`krel-trust`, pauseID, false},
		{`k8s-releng-prod\.iam\.gserviceaccount\.com`, pauseID, false},
		{`a|b`, "xb", false},
	} {
		re, err := anchored(c.re)
		if err != nil {
			t.Fatal(err)
		}
		if m := regexp.MustCompile(re).MatchString(c.id); m != c.match {
			t.Errorf("%q matches %q: %v, want %v", c.re, c.id, m, c.match)
		}
	}
	for _, re := range []string{`x)|(.*`, `x\Q`} {
		if _, err := anchored(re); err == nil {
			t.Errorf("%q accepted", re)
		}
	}
}

// The first fetch of the trusted root has no context of its own; the caller's still bounds the wait.
func TestTrustedRootContext(t *testing.T) {
	rootMu.Lock()
	fetch = nil // as in a fresh process
	rootMu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := trustedRoot(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want the caller's cancellation", err)
	}
}

func TestKeyless(t *testing.T) {
	if testing.Short() {
		t.Skip("network")
	}
	keyless := func(subject, re string) v1alpha1.TrustedSignerSpec {
		return v1alpha1.TrustedSignerSpec{Keyless: &v1alpha1.Keyless{Issuer: googleIssuer, Subject: subject, SubjectRegExp: re}}
	}
	const legacyMismatch, bundleMismatch = "none of the expected identities matched", "expected SAN value"
	for _, c := range []struct {
		name, target string
		signer       v1alpha1.TrustedSignerSpec
		wantErr      string // "" when it must verify
	}{
		{"legacy, right subject", pauseTarget, keyless(pauseID, ""), ""},
		{"legacy, right regexp", pauseTarget, keyless("", `.*@k8s-releng-prod\.iam\.gserviceaccount\.com`), ""},
		{"legacy, wrong subject", pauseTarget, keyless("someone@example.com", ""), legacyMismatch},
		{"legacy, substring regexp", pauseTarget, keyless("", "krel-trust"), legacyMismatch},
		{"bundle, right subject", cosignTarget, keyless(cosignID, ""), ""},
		{"bundle, wrong subject", cosignTarget, keyless("someone@example.com", ""), bundleMismatch},
		{"bundle, substring regexp", cosignTarget, keyless("", "keyless@projectsigstore"), "SAN"},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			err := Image(ctx, c.target, c.signer)
			if (c.wantErr == "" && err != nil) || (c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr))) {
				t.Fatalf("got %v, want %q", err, c.wantErr)
			}
		})
	}
}

func TestUnreachable(t *testing.T) {
	if testing.Short() {
		t.Skip("network")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	err := Image(ctx, "192.0.2.1:5000/x"+zeroDigest, v1alpha1.TrustedSignerSpec{Key: otherKey(t)}) // TEST-NET-1 drops everything
	if el := time.Since(start); err == nil || el > 7*time.Second {
		t.Fatalf("got %v after %s, want an error within the 5s deadline", err, el)
	}
}
