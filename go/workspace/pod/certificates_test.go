package pod

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// testCA is a root and the intermediate pods' certificates are signed by, written to files.
type testCA struct {
	roots    *x509.CertPool
	certFile string
	keyFile  string
	notAfter time.Time
}

// newTestCA writes an intermediate expiring at notAfter, its key in PKCS#8 or else SEC 1.
func newTestCA(t *testing.T, notAfter time.Time, pkcs8 bool) *testCA {
	t.Helper()
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	rootTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "root"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(1000 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTemplate, rootTemplate, &rootKey.PublicKey, rootKey)
	require.NoError(t, err)
	root, err := x509.ParseCertificate(rootDER)
	require.NoError(t, err)
	intermediateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	intermediateTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "workspace pods"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              notAfter,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	intermediateDER, err := x509.CreateCertificate(rand.Reader, intermediateTemplate, root, &intermediateKey.PublicKey, rootKey)
	require.NoError(t, err)
	keyBlock := &pem.Block{Type: "EC PRIVATE KEY"}
	if pkcs8 {
		keyBlock.Type = "PRIVATE KEY"
		keyBlock.Bytes, err = x509.MarshalPKCS8PrivateKey(intermediateKey)
	} else {
		keyBlock.Bytes, err = x509.MarshalECPrivateKey(intermediateKey)
	}
	require.NoError(t, err)
	directory := t.TempDir()
	ca := &testCA{
		roots:    x509.NewCertPool(),
		certFile: filepath.Join(directory, "ca.crt"),
		keyFile:  filepath.Join(directory, "ca.key"),
		notAfter: notAfter.Truncate(time.Second),
	}
	ca.roots.AddCert(root)
	require.NoError(t, os.WriteFile(ca.certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: intermediateDER}), 0o600))
	require.NoError(t, os.WriteFile(ca.keyFile, pem.EncodeToMemory(keyBlock), 0o600))
	return ca
}

// rotate replaces the files with another's, as the platform does.
func (ca *testCA) rotate(t *testing.T, other *testCA) {
	t.Helper()
	for source, destination := range map[string]string{other.certFile: ca.certFile, other.keyFile: ca.keyFile} {
		content, err := os.ReadFile(source)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(destination, content, 0o600))
	}
	ca.roots, ca.notAfter = other.roots, other.notAfter
}

// issued is what a test checks of a certificate.
type issued struct {
	DNSNames    []string
	NotBefore   time.Time
	NotAfter    time.Time
	ExtKeyUsage []x509.ExtKeyUsage
	Curve       elliptic.Curve
}

// verify checks a Secret's certificate verifies for the pod against the CA's root at now, and returns it.
func (ca *testCA) verify(t *testing.T, secret *corev1.Secret, podName string, now time.Time) issued {
	t.Helper()
	var certificates []*x509.Certificate
	for rest := secret.Data[corev1.TLSCertKey]; ; {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			break
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		require.NoError(t, err)
		certificates = append(certificates, certificate)
	}
	require.Len(t, certificates, 2)
	intermediates := x509.NewCertPool()
	intermediates.AddCert(certificates[1])
	leaf := certificates[0]
	verifyOptions := x509.VerifyOptions{DNSName: ServerName(podName, testNamespace), Roots: ca.roots, Intermediates: intermediates, CurrentTime: now}
	_, err := leaf.Verify(verifyOptions)
	require.NoError(t, err)
	return issued{
		DNSNames:    leaf.DNSNames,
		NotBefore:   leaf.NotBefore,
		NotAfter:    leaf.NotAfter,
		ExtKeyUsage: leaf.ExtKeyUsage,
		Curve:       leaf.PublicKey.(*ecdsa.PublicKey).Curve,
	}
}

func testCertificatesPod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ws-1", Namespace: testNamespace, UID: "uid-1"}}
}

func TestCertificatesEnsure(t *testing.T) {
	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	workspacePod := testCertificatesPod()
	getSecret := func(t *testing.T, clientset *fake.Clientset) *corev1.Secret {
		t.Helper()
		secret, err := clientset.CoreV1().Secrets(testNamespace).Get(ctx, "ws-1-tls", metav1.GetOptions{})
		require.NoError(t, err)
		return secret
	}

	t.Run("issues a missing certificate, owned by its pod", func(t *testing.T) {
		ca := newTestCA(t, now.Add(1000*time.Hour), true)
		clientset := fake.NewClientset()
		certificates := NewCertificates(clientset, testNamespace, ca.certFile, ca.keyFile)
		require.NoError(t, certificates.Ensure(ctx, workspacePod, now))

		secret := getSecret(t, clientset)
		require.Equal(t, issued{
			DNSNames:    []string{"ws-1.workspaces.workspace.internal"},
			NotBefore:   now.Add(-5 * time.Minute).UTC(),
			NotAfter:    now.Add(24 * time.Hour).UTC(),
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			Curve:       elliptic.P256(),
		}, ca.verify(t, secret, "ws-1", now))
		secret.TypeMeta, secret.ManagedFields, secret.Data = metav1.TypeMeta{}, nil, nil
		require.Equal(t, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "ws-1-tls",
				Namespace:       testNamespace,
				Labels:          map[string]string{LabelName: "workspace-tls"},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "ws-1", UID: "uid-1"}},
			},
			Type: corev1.SecretTypeTLS,
		}, secret)
	})

	t.Run("caps the lifetime at the CA's", func(t *testing.T) {
		ca := newTestCA(t, now.Add(2*time.Hour), false)
		clientset := fake.NewClientset()
		certificates := NewCertificates(clientset, testNamespace, ca.certFile, ca.keyFile)
		require.NoError(t, certificates.Ensure(ctx, workspacePod, now))
		secret := getSecret(t, clientset)
		require.Equal(t, ca.notAfter.UTC(), ca.verify(t, secret, "ws-1", now).NotAfter)

		// Under the renewal margin, but another would not last longer.
		require.NoError(t, certificates.Ensure(ctx, workspacePod, now.Add(time.Hour)))
		require.Equal(t, secret, getSecret(t, clientset))
	})

	t.Run("renews", func(t *testing.T) {
		for _, test := range []struct {
			name    string
			prepare func(t *testing.T, ca *testCA, clientset *fake.Clientset) time.Time
			renewed bool
		}{
			{
				name:    "a fresh certificate is kept",
				prepare: func(*testing.T, *testCA, *fake.Clientset) time.Time { return now.Add(15 * time.Hour) },
			},
			{
				name:    "near expiry",
				prepare: func(*testing.T, *testCA, *fake.Clientset) time.Time { return now.Add(17 * time.Hour) },
				renewed: true,
			},
			{
				name: "from another CA",
				prepare: func(t *testing.T, ca *testCA, _ *fake.Clientset) time.Time {
					ca.rotate(t, newTestCA(t, now.Add(1000*time.Hour), true))
					return now
				},
				renewed: true,
			},
			{
				name: "unparsable",
				prepare: func(t *testing.T, _ *testCA, clientset *fake.Clientset) time.Time {
					secret := getSecret(t, clientset)
					secret.Data[corev1.TLSCertKey] = []byte("garbage")
					_, err := clientset.CoreV1().Secrets(testNamespace).Update(ctx, secret, metav1.UpdateOptions{})
					require.NoError(t, err)
					return now
				},
				renewed: true,
			},
			{
				name: "of a previous pod of the same name",
				prepare: func(t *testing.T, _ *testCA, clientset *fake.Clientset) time.Time {
					secret := getSecret(t, clientset)
					secret.OwnerReferences[0].UID = "uid-0"
					_, err := clientset.CoreV1().Secrets(testNamespace).Update(ctx, secret, metav1.UpdateOptions{})
					require.NoError(t, err)
					return now
				},
				renewed: true,
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				ca := newTestCA(t, now.Add(1000*time.Hour), true)
				clientset := fake.NewClientset()
				certificates := NewCertificates(clientset, testNamespace, ca.certFile, ca.keyFile)
				require.NoError(t, certificates.Ensure(ctx, workspacePod, now))
				at := test.prepare(t, ca, clientset)
				before := getSecret(t, clientset)

				require.NoError(t, certificates.Ensure(ctx, workspacePod, at))
				after := getSecret(t, clientset)
				if !test.renewed {
					require.Equal(t, before, after)
					return
				}
				require.NotEqual(t, before.Data, after.Data)
				require.Equal(t, at.Add(24*time.Hour).UTC(), ca.verify(t, after, "ws-1", at).NotAfter)
				require.Equal(t, []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "ws-1", UID: "uid-1"}}, after.OwnerReferences)
			})
		}
	})

	t.Run("fails", func(t *testing.T) {
		for _, test := range []struct {
			name     string
			prepare  func(t *testing.T, ca *testCA, clientset *fake.Clientset)
			expected string
		}{
			{
				name:     "on an unreadable CA",
				prepare:  func(t *testing.T, ca *testCA, _ *fake.Clientset) { require.NoError(t, os.Remove(ca.keyFile)) },
				expected: "reading pod CA key",
			},
			{
				name: "on an expired CA",
				prepare: func(t *testing.T, ca *testCA, _ *fake.Clientset) {
					ca.rotate(t, newTestCA(t, now.Add(-time.Minute), true))
				},
				expected: "pod CA expired",
			},
			{
				name:     "on a failed get",
				prepare:  func(_ *testing.T, _ *testCA, clientset *fake.Clientset) { failSecrets(clientset, "get") },
				expected: "getting secret ws-1-tls: apiserver down",
			},
			{
				name:     "on a failed create",
				prepare:  func(_ *testing.T, _ *testCA, clientset *fake.Clientset) { failSecrets(clientset, "create") },
				expected: "creating secret ws-1-tls: apiserver down",
			},
			{
				name: "on a failed update",
				prepare: func(t *testing.T, ca *testCA, clientset *fake.Clientset) {
					certificates := NewCertificates(clientset, testNamespace, ca.certFile, ca.keyFile)
					require.NoError(t, certificates.Ensure(ctx, workspacePod, now.Add(-20*time.Hour)))
					failSecrets(clientset, "update")
				},
				expected: "updating secret ws-1-tls: apiserver down",
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				ca := newTestCA(t, now.Add(1000*time.Hour), true)
				clientset := fake.NewClientset()
				test.prepare(t, ca, clientset)
				certificates := NewCertificates(clientset, testNamespace, ca.certFile, ca.keyFile)
				require.ErrorContains(t, certificates.Ensure(ctx, workspacePod, now), test.expected)
			})
		}
	})
}

// failSecrets fails every Secret call of a verb.
func failSecrets(clientset *fake.Clientset, verb string) {
	clientset.PrependReactor(verb, "secrets", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, errors.New("apiserver down")
	})
}

func TestTLSNames(t *testing.T) {
	require.Equal(t, "ws-1-tls", TLSSecretName("ws-1"))
	require.Equal(t, "ws-1.workspaces.workspace.internal", ServerName("ws-1", "workspaces"))
}
