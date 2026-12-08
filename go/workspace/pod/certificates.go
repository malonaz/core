package pod

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

const (
	// tlsLabelValue selects the Secrets holding workspace pods' certificates.
	tlsLabelValue = "workspace-tls"

	certificateLifetime = 24 * time.Hour
	// certificateBackdate tolerates clocks behind the manager's.
	certificateBackdate = 5 * time.Minute
	// certificateRenewBefore leaves the reconciler hours of retries before a certificate expires.
	certificateRenewBefore = 8 * time.Hour
)

// TLSSecretName is the Secret holding a pod's certificate, mounted at /etc/certs.
func TLSSecretName(podName string) string {
	return podName + "-tls"
}

// ServerName is the one name a pod's certificate holds: its clients dial its IP and verify this.
func ServerName(podName, namespace string) string {
	return podName + "." + namespace + ".workspace.internal"
}

// Certificates issues each workspace pod a certificate of its own, signed by an intermediate CA
// rotated on disk: a pod's key lets it impersonate no other.
type Certificates struct {
	secrets    typedcorev1.SecretInterface
	caCertFile string
	caKeyFile  string
}

// NewCertificates writes the certificates of a namespace's pods with the CA of the files, read at
// each issuance.
func NewCertificates(clientset kubernetes.Interface, namespace, caCertFile, caKeyFile string) *Certificates {
	return &Certificates{secrets: clientset.CoreV1().Secrets(namespace), caCertFile: caCertFile, caKeyFile: caKeyFile}
}

// Ensure issues a pod its certificate unless its Secret holds one for it, from the current CA,
// valid for certificateRenewBefore more. A Secret is updated in place: the kubelet carries it to
// the pod's volume, whose server serves it from the next handshake.
func (c *Certificates) Ensure(ctx context.Context, pod *corev1.Pod, now time.Time) error {
	ca, err := c.loadCA()
	if err != nil {
		return err
	}
	name := TLSSecretName(pod.Name)
	existing, err := c.secrets.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("getting secret %s: %w", name, err)
		}
		secret, err := tlsSecret(ca, pod, now)
		if err != nil {
			return err
		}
		if _, err := c.secrets.Create(ctx, secret, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("creating secret %s: %w", name, err)
		}
		return nil
	}
	if !needsRenewal(existing, ca, pod, now) {
		return nil
	}
	secret, err := tlsSecret(ca, pod, now)
	if err != nil {
		return err
	}
	secret.ResourceVersion = existing.ResourceVersion
	if _, err := c.secrets.Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("updating secret %s: %w", name, err)
	}
	return nil
}

// loadCA reads the CA: its certificate file may carry the chain above it, which pods serve too.
func (c *Certificates) loadCA() (*tls.Certificate, error) {
	certPEM, err := os.ReadFile(c.caCertFile)
	if err != nil {
		return nil, fmt.Errorf("reading pod CA certificate: %w", err)
	}
	keyPEM, err := os.ReadFile(c.caKeyFile)
	if err != nil {
		return nil, fmt.Errorf("reading pod CA key: %w", err)
	}
	ca, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("loading pod CA: %w", err)
	}
	if !ca.Leaf.IsCA {
		return nil, errors.New("pod CA certificate is not a CA")
	}
	return &ca, nil
}

// needsRenewal reports whether a Secret fails to hold a certificate of the pod, chaining to the CA,
// valid for certificateRenewBefore more. One the CA's expiry caps is kept: another would not last longer.
func needsRenewal(secret *corev1.Secret, ca *tls.Certificate, pod *corev1.Pod, now time.Time) bool {
	if !slices.ContainsFunc(secret.OwnerReferences, func(ownerReference metav1.OwnerReference) bool { return ownerReference.UID == pod.UID }) {
		return true
	}
	certificate, err := tls.X509KeyPair(secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey])
	if err != nil {
		return true
	}
	leaf := certificate.Leaf
	if !slices.EqualFunc(certificate.Certificate[1:], ca.Certificate, bytes.Equal) || leaf.CheckSignatureFrom(ca.Leaf) != nil {
		return true
	}
	if !slices.Equal(leaf.DNSNames, []string{ServerName(pod.Name, pod.Namespace)}) {
		return true
	}
	return leaf.NotAfter.Sub(now) < certificateRenewBefore && leaf.NotAfter.Before(ca.Leaf.NotAfter)
}

// tlsSecret issues a pod's certificate into its Secret, owned by the pod: it goes with it.
func tlsSecret(ca *tls.Certificate, pod *corev1.Pod, now time.Time) (*corev1.Secret, error) {
	notAfter := now.Add(certificateLifetime)
	if ca.Leaf.NotAfter.Before(notAfter) {
		notAfter = ca.Leaf.NotAfter
	}
	if !notAfter.After(now) {
		return nil, fmt.Errorf("pod CA expired at %s", ca.Leaf.NotAfter)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generating key: %w", err)
	}
	serialNumber, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, fmt.Errorf("generating serial number: %w", err)
	}
	serverName := ServerName(pod.Name, pod.Namespace)
	template := &x509.Certificate{
		SerialNumber: serialNumber,
		Subject:      pkix.Name{CommonName: serverName},
		DNSNames:     []string{serverName},
		NotBefore:    now.Add(-certificateBackdate),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.Leaf, &key.PublicKey, ca.PrivateKey)
	if err != nil {
		return nil, fmt.Errorf("signing certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("marshaling key: %w", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	for _, chainDER := range ca.Certificate {
		certPEM = append(certPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: chainDER})...)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            TLSSecretName(pod.Name),
			Namespace:       pod.Namespace,
			Labels:          map[string]string{LabelName: tlsLabelValue},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: pod.Name, UID: pod.UID}},
		},
		Type: corev1.SecretTypeTLS,
		Data: map[string][]byte{
			corev1.TLSCertKey:       certPEM,
			corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
		},
	}
	return secret, nil
}
