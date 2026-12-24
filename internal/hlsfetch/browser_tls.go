package hlsfetch

import (
	"context"
	stdtls "crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"time"

	utls "github.com/refraction-networking/utls"
)

const browserTLSHandshakeTimeout = 10 * time.Second

// browserTLSDialer supplies Chrome-shaped ClientHello messages while leaving
// HTTP connection pooling and HTTP/2 framing to net/http. The session cache is
// shared by connections to the same origin, as it is for a browser tab.
type browserTLSDialer struct {
	rootCAs      *x509.CertPool
	sessionCache utls.ClientSessionCache
}

func utlsSessionCache() utls.ClientSessionCache {
	return utls.NewLRUClientSessionCache(4)
}

func (d browserTLSDialer) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("split TLS address %q: %w", address, err)
	}

	raw, err := (&net.Dialer{
		Timeout:   defaultConnectTimeout,
		KeepAlive: 30 * time.Second,
	}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}

	config := &utls.Config{
		ServerName:         host,
		MinVersion:         utls.VersionTLS12,
		RootCAs:            d.rootCAs,
		ClientSessionCache: d.sessionCache,
	}
	conn := utls.UClient(raw, config, utls.HelloChrome_131)
	handshakeCtx, cancel := context.WithTimeout(ctx, browserTLSHandshakeTimeout)
	defer cancel()
	if err := conn.HandshakeContext(handshakeCtx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return &browserTLSConn{UConn: conn}, nil
}

// browserTLSConn adapts uTLS's connection-state type to the interface that
// net/http.Transport uses to select the negotiated HTTP protocol.
type browserTLSConn struct {
	*utls.UConn
}

func (c *browserTLSConn) ConnectionState() stdtls.ConnectionState {
	state := c.UConn.ConnectionState()
	return stdtls.ConnectionState{
		Version:                     state.Version,
		HandshakeComplete:           state.HandshakeComplete,
		DidResume:                   state.DidResume,
		CipherSuite:                 state.CipherSuite,
		NegotiatedProtocol:          state.NegotiatedProtocol,
		NegotiatedProtocolIsMutual:  state.NegotiatedProtocolIsMutual,
		ServerName:                  state.ServerName,
		PeerCertificates:            state.PeerCertificates,
		VerifiedChains:              state.VerifiedChains,
		SignedCertificateTimestamps: state.SignedCertificateTimestamps,
		OCSPResponse:                state.OCSPResponse,
		TLSUnique:                   state.TLSUnique,
	}
}
