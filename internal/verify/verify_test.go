package verify

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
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
	"github.com/sigstore/cosign/v3/pkg/oci/mutate"
	ociremote "github.com/sigstore/cosign/v3/pkg/oci/remote"
	"github.com/sigstore/cosign/v3/pkg/oci/static"
	protobundle "github.com/sigstore/protobuf-specs/gen/pb-go/bundle/v1"
	protocommon "github.com/sigstore/protobuf-specs/gen/pb-go/common/v1"
	protodsse "github.com/sigstore/protobuf-specs/gen/pb-go/dsse"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/sign"
	"github.com/sigstore/sigstore/pkg/signature/payload"
	"google.golang.org/protobuf/encoding/protojson"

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

// attacker is a repository pusher's own key and a self-signed certificate for it.
type attacker struct {
	key     *ecdsa.PrivateKey
	certDER []byte
}

func newAttacker(t *testing.T) *attacker {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		EmailAddresses: []string{"attacker@example.com"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	return &attacker{key: k, certDER: der}
}

func (a *attacker) sign(t *testing.T, msg []byte) []byte {
	t.Helper()
	h := sha256.Sum256(msg)
	s, err := ecdsa.SignASN1(rand.Reader, a.key, h[:])
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A .sig layer signed with the pusher's key and carrying the pusher's certificate does not pass a key signer.
func TestAttackLegacyCertificate(t *testing.T) {
	h := newHermetic(t, false)
	d := h.push(t, "victim")
	a := newAttacker(t)
	p, err := payload.Cosign{Image: d}.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.certDER})
	sig, err := static.NewSignature(p, base64.StdEncoding.EncodeToString(a.sign(t, p)), static.WithCertChain(certPEM, certPEM))
	if err != nil {
		t.Fatal(err)
	}
	se, err := ociremote.SignedEntity(d)
	if err != nil {
		t.Fatal(err)
	}
	if se, err = mutate.AttachSignatureToEntity(se, sig); err != nil {
		t.Fatal(err)
	}
	if err := ociremote.WriteSignatures(d.Repository, se); err != nil {
		t.Fatal(err)
	}
	if err := Image(t.Context(), d.String(), v1alpha1.TrustedSignerSpec{Key: h.pub}); err == nil || !strings.Contains(err.Error(), "invalid signature") {
		t.Fatalf("got %v, want the pusher's signature refused", err)
	}
}

// A sign/v1 bundle signed by the pusher with a certificate as verification material does not pass a key signer.
func TestAttackBundleCertificate(t *testing.T) {
	h := newHermetic(t, false)
	d := h.push(t, "victim")
	a := newAttacker(t)
	stmt := []byte(`{"_type":"https://in-toto.io/Statement/v1","subject":[{"name":"x","digest":{"sha256":"` +
		strings.TrimPrefix(d.DigestStr(), "sha256:") + `"}}],"predicateType":"https://sigstore.dev/cosign/sign/v1","predicate":{}}`)
	const pt = "application/vnd.in-toto+json"
	b, err := protojson.Marshal(&protobundle.Bundle{
		MediaType: "application/vnd.dev.sigstore.bundle.v0.3+json",
		VerificationMaterial: &protobundle.VerificationMaterial{
			Content: &protobundle.VerificationMaterial_Certificate{Certificate: &protocommon.X509Certificate{RawBytes: a.certDER}},
		},
		Content: &protobundle.Bundle_DsseEnvelope{DsseEnvelope: &protodsse.Envelope{
			Payload: stmt, PayloadType: pt, Signatures: []*protodsse.Signature{{Sig: a.sign(t, fmt.Appendf(nil, "DSSEv1 %d %s %d %s", len(pt), pt, len(stmt), stmt))}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ociremote.WriteAttestationNewBundleFormat(d, b, "https://sigstore.dev/cosign/sign/v1"); err != nil {
		t.Fatal(err)
	}
	if err := Image(t.Context(), d.String(), v1alpha1.TrustedSignerSpec{Key: h.pub}); err == nil || !strings.Contains(err.Error(), "expected key signature, not certificate") {
		t.Fatalf("got %v, want the certificate refused", err)
	}
}

// With a tag and a digest, the digest is verified, not the tag.
func TestAttackTagPlusDigest(t *testing.T) {
	h := newHermetic(t, false)
	signed, unsigned := h.push(t, "app"), h.push(t, "app")
	h.sign(t, signed, false)
	img, err := remote.Image(signed)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(signed.Context().Tag("latest"), img); err != nil {
		t.Fatal(err)
	}
	if err := Image(t.Context(), h.host+"/app:latest@"+unsigned.DigestStr(), v1alpha1.TrustedSignerSpec{Key: h.pub}); err == nil {
		t.Fatal("the tag of a signed image made an unsigned digest pass")
	}
	if err := Image(t.Context(), h.host+"/app:other@"+signed.DigestStr(), v1alpha1.TrustedSignerSpec{Key: h.pub}); err != nil {
		t.Fatalf("signed digest with a tag: %v", err)
	}
}

// hostile is a registry run by whoever writes the ImagePatch: it answers /v2/ and the given paths, 404 elsewhere, and
// counts requests. It returns the target in repository x.
func hostile(t *testing.T, paths map[string]http.HandlerFunc) (string, *atomic.Int64) {
	t.Helper()
	reqs := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs.Add(1)
		if h, ok := paths[r.URL.Path]; ok {
			h(w, r)
		} else if r.URL.Path != "/v2/" {
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://") + "/x" + zeroDigest, reqs
}

var (
	sigTagPath    = "/v2/x/manifests/sha256-" + strings.TrimPrefix(zeroDigest, "@sha256:") + ".sig"
	referrersPath = "/v2/x/referrers/" + strings.TrimPrefix(zeroDigest, "@")
)

func sha(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }

func serve(contentType string, body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		w.Write(body)
	}
}

// manifest is an OCI manifest with one layer; extra is appended to the layer's descriptor.
func manifest(mediaType string, size int, digest, extra string) []byte {
	return fmt.Appendf(nil, `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json",`+
		`"config":{"mediaType":"application/vnd.oci.empty.v1+json","size":2,"digest":%q},"layers":[{"mediaType":%q,"size":%d,"digest":%q%s}]}`,
		sha([]byte("{}")), mediaType, size, digest, extra)
}

// index is an OCI index listing n manifests that do not exist.
func index(n int) []byte {
	b := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[`)
	for i := range n {
		if i > 0 {
			b = append(b, ',')
		}
		b = fmt.Appendf(b, `{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":1,"digest":"sha256:%064x"}`, i)
	}
	return append(b, "]}"...)
}

const ociManifest, ociIndex = "application/vnd.oci.image.manifest.v1+json", "application/vnd.oci.image.index.v1+json"

// largeSig is a .sig manifest whose one layer declares 120MiB.
var largeSig = manifest("application/vnd.dev.cosign.simplesigning.v1+json", 120<<20, largeLayer, `,"annotations":{"dev.cosignproject.cosign/signature":"AAAA"}`)

var largeLayer = "sha256:" + strings.Repeat("cd", 32)

// A .sig layer that declares 120MiB is refused before it is fetched, which also shows the 32KiB cap parsed.
func TestHostileLargeSignature(t *testing.T) {
	var blobGets atomic.Int64
	target, _ := hostile(t, map[string]http.HandlerFunc{
		sigTagPath:                  serve(ociManifest, largeSig),
		"/v2/x/blobs/" + largeLayer: func(w http.ResponseWriter, r *http.Request) { blobGets.Add(1); http.NotFound(w, r) },
	})
	err := Image(t.Context(), target, v1alpha1.TrustedSignerSpec{Key: otherKey(t)})
	if err == nil || !strings.Contains(err.Error(), "exceeded the limit (32768)") || blobGets.Load() != 0 {
		t.Fatalf("got %v after %d blob GETs, want the layer refused at 32KiB without a fetch", err, blobGets.Load())
	}
}

// A bundle referrer of 1MiB packed into about 1KiB of gzip is refused at 32KiB of decompressed bytes.
func TestHostileGzipBundle(t *testing.T) {
	var gz bytes.Buffer
	zw, err := gzip.NewWriterLevel(&gz, gzip.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	io.WriteString(zw, `{"mediaType":"application/vnd.dev.sigstore.bundle.v0.3+json","verificationMaterial":{"publicKey":{"hint":"x"}},`+
		`"dsseEnvelope":{"payloadType":"application/vnd.in-toto+json","signatures":[{"sig":"AAAA"}],"payload":"`)
	zw.Write(bytes.Repeat([]byte("A"), 1<<20))
	io.WriteString(zw, `"}}`)
	zw.Close()
	blob := gz.Bytes()
	m := manifest("application/vnd.dev.sigstore.bundle.v0.3+json", len(blob), sha(blob), "")
	target, _ := hostile(t, map[string]http.HandlerFunc{
		referrersPath: serve(ociIndex, fmt.Appendf(nil, `{"schemaVersion":2,"mediaType":%q,"manifests":[{"mediaType":%q,"size":%d,"digest":%q}]}`,
			ociIndex, ociManifest, len(m), sha(m))),
		"/v2/x/manifests/" + sha(m): serve(ociManifest, m),
		"/v2/x/blobs/" + sha(blob):  serve("application/octet-stream", blob),
	})
	if err := Image(t.Context(), target, v1alpha1.TrustedSignerSpec{Key: otherKey(t)}); err == nil || !strings.Contains(err.Error(), "no valid bundles exist") {
		t.Fatalf("got %v, want the bundle refused before it is parsed", err)
	}
}

// An index of thousands of referrers stops at the request budget, and leaves the legacy path its own.
func TestHostileManyReferrers(t *testing.T) {
	target, reqs := hostile(t, map[string]http.HandlerFunc{referrersPath: serve(ociIndex, index(2000)), sigTagPath: serve(ociManifest, largeSig)})
	err := Image(t.Context(), target, v1alpha1.TrustedSignerSpec{Key: otherKey(t)})
	if err == nil || !strings.Contains(err.Error(), "exceeded the limit") || reqs.Load() > 2*maxRequests {
		t.Fatalf("got %v after %d requests, want at most %d and the legacy path to reach the .sig", err, reqs.Load(), 2*maxRequests)
	}
}

// A response of 1 to 2MiB is refused within the deadline: a referrers index, small on the wire with HTTP gzip, or a .sig manifest.
func TestHostileLargeResponse(t *testing.T) {
	idx := index(10_000)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write(idx)
	zw.Close()
	sig := manifest("application/vnd.dev.cosign.simplesigning.v1+json", 1, sha([]byte("x")),
		`,"annotations":{"dev.cosignproject.cosign/signature":"AAAA","pad":"`+strings.Repeat("A", 3<<19)+`"}`)
	for _, c := range []struct {
		name string
		size int
		path string
		h    http.HandlerFunc
	}{
		{"referrers index", len(idx), referrersPath, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", ociIndex)
			w.Header().Set("Content-Encoding", "gzip")
			w.Write(gz.Bytes())
		}},
		{".sig manifest", len(sig), sigTagPath, serve(ociManifest, sig)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.size <= 1<<20 || c.size >= 2<<20 {
				t.Fatalf("response of %d bytes, want 1 to 2MiB", c.size)
			}
			target, _ := hostile(t, map[string]http.HandlerFunc{c.path: c.h})
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			start := time.Now()
			err := Image(ctx, target, v1alpha1.TrustedSignerSpec{Key: otherKey(t)})
			if el := time.Since(start); err == nil || !strings.Contains(err.Error(), "registry responses exceed") || el > 3*time.Second {
				t.Fatalf("got %v after %s, want the response refused within the 2s deadline", err, el)
			}
		})
	}
}

// Response headers are capped too: the body budget does not count them.
func TestHostileLargeHeader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Pad", strings.Repeat("A", 100<<10))
	}))
	defer srv.Close()
	err := Image(t.Context(), strings.TrimPrefix(srv.URL, "http://")+"/x"+zeroDigest, v1alpha1.TrustedSignerSpec{Key: otherKey(t)})
	if err == nil || !strings.Contains(err.Error(), "headers exceeded") {
		t.Fatalf("got %v, want the response headers refused", err)
	}
}

// Error bodies stay out of the error, which reaches the ImagePatch status: the target may name any internal service.
func TestHostileErrorBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, "internal-only SECRET-BODY")
	}))
	defer srv.Close()
	err := Image(t.Context(), strings.TrimPrefix(srv.URL, "http://")+"/x"+zeroDigest, v1alpha1.TrustedSignerSpec{Key: otherKey(t)})
	if err == nil || strings.Contains(err.Error(), "SECRET-BODY") {
		t.Fatalf("got %v, want an error without the response body", err)
	}
}

// A registry answering 503 is not retried: the retry sleeps ignore the deadline.
func TestNoRetries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	start := time.Now()
	err := Image(t.Context(), strings.TrimPrefix(srv.URL, "http://")+"/x"+zeroDigest, v1alpha1.TrustedSignerSpec{Key: otherKey(t)})
	if el := time.Since(start); err == nil || el > time.Second {
		t.Fatalf("got %v after %s, want a quick error", err, el)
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
