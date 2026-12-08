package pc

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
)

const dtlsCertRotateInterval = 24 * time.Hour

var dtlsCertCache struct {
	mu        sync.RWMutex
	cert      *webrtc.Certificate
	generated time.Time
}

// CachedDTLSCertificate returns a process-wide ECDSA P-256 DTLS certificate rotated
// every 24 hours (pion generates 30-day self-signed certificates). Sharing an immutable
// certificate across peer connections avoids per-join ECDSA keygen and X.509 signing.
func CachedDTLSCertificate() (*webrtc.Certificate, error) {
	now := time.Now()
	dtlsCertCache.mu.RLock()
	if dtlsCertCache.cert != nil && now.Sub(dtlsCertCache.generated) < dtlsCertRotateInterval {
		cert := dtlsCertCache.cert
		dtlsCertCache.mu.RUnlock()
		return cert, nil
	}
	dtlsCertCache.mu.RUnlock()

	dtlsCertCache.mu.Lock()
	defer dtlsCertCache.mu.Unlock()
	now = time.Now()
	if dtlsCertCache.cert != nil && now.Sub(dtlsCertCache.generated) < dtlsCertRotateInterval {
		return dtlsCertCache.cert, nil
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	cert, err := webrtc.GenerateCertificate(key)
	if err != nil {
		return nil, err
	}
	dtlsCertCache.cert = cert
	dtlsCertCache.generated = now
	return cert, nil
}
