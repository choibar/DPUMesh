package main

// The DPU's local control session (src/transport/control/local_control_session.c):
// TLS 1.3 with this node's client certificate, then fixed little-endian frames.
// The DPU speaks first with the session id; every request echoes it with a
// sequence number that only grows.

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	operationPing            = 1
	operationFunctionRelease = 5
	operationFunctionReady   = 6

	statusOK      = 0
	statusPending = 3

	dialTimeout    = 3 * time.Second
	requestTimeout = 5 * time.Second
)

var (
	protocolMagic = [8]byte([]byte("DMESHLC2"))
	errPending    = errors.New("pending")
)

// controlRequest is struct dmesh_local_request of local_registration_protocol.h.
type controlRequest struct {
	Operation uint8
	_         [7]byte
	Sequence  uint64
	Session   [16]byte
	Subject   functionUse
}

// functionUse is what a function operation is about: one Pod's use of one SF.
type functionUse struct {
	Vhca   uint16
	PodUID [16]byte
	_      [14]byte
}

// controlResponse is struct dmesh_local_response.
type controlResponse struct {
	Magic    [8]byte
	Session  [16]byte
	Sequence uint64
	Status   uint32
}

type dpuControl struct {
	address   string
	tlsConfig *tls.Config

	mu       sync.Mutex
	conn     *tls.Conn
	session  [16]byte
	sequence uint64
}

func newDPUControl(address, serverName, ca, cert, key string) (*dpuControl, error) {
	// Read for every connection: another program renews the file.
	loadCertificate := func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		pair, err := tls.LoadX509KeyPair(cert, key)
		return &pair, err
	}
	if _, err := loadCertificate(nil); err != nil {
		return nil, fmt.Errorf("node certificate: %w", err)
	}
	pem, err := os.ReadFile(ca)
	if err != nil {
		return nil, fmt.Errorf("DPU CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("DPU CA %s holds no certificate", ca)
	}
	return &dpuControl{address: address, tlsConfig: &tls.Config{
		GetClientCertificate: loadCertificate, RootCAs: pool, ServerName: serverName,
		MinVersion: tls.VersionTLS13,
	}}, nil
}

func (d *dpuControl) connectLocked() error {
	dialer := &net.Dialer{Timeout: dialTimeout}
	conn, err := tls.DialWithDialer(dialer, "tcp", d.address, d.tlsConfig)
	if err != nil {
		return err
	}
	_ = conn.SetDeadline(time.Now().Add(requestTimeout))
	var greeting controlResponse
	if err := binary.Read(conn, binary.LittleEndian, &greeting); err != nil {
		conn.Close()
		return err
	}
	expected := controlResponse{Magic: protocolMagic, Session: greeting.Session, Status: statusOK}
	if greeting != expected || greeting.Session == [16]byte{} {
		conn.Close()
		return errors.New("DPU control session refused")
	}
	d.conn, d.session, d.sequence = conn, greeting.Session, 0
	return nil
}

// exchangeLocked sends one request and returns the status the DPU answers with.
func (d *dpuControl) exchangeLocked(operation uint8, subject functionUse) (uint32, error) {
	d.sequence++
	request := controlRequest{
		Operation: operation, Sequence: d.sequence, Session: d.session, Subject: subject,
	}
	_ = d.conn.SetDeadline(time.Now().Add(requestTimeout))
	if err := binary.Write(d.conn, binary.LittleEndian, &request); err != nil {
		return 0, err
	}
	var response controlResponse
	if err := binary.Read(d.conn, binary.LittleEndian, &response); err != nil {
		return 0, err
	}
	if response.Magic != protocolMagic || response.Session != d.session ||
		response.Sequence != d.sequence {
		return 0, errors.New("DPU control reply does not match the request")
	}
	return response.Status, nil
}

// request returns nil (OK), errPending, or an error; a broken session is
// reopened on the next call.
func (d *dpuControl) request(operation uint8, subject functionUse) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.conn == nil {
		if err := d.connectLocked(); err != nil {
			return fmt.Errorf("DPU control %s: %w", d.address, err)
		}
	}
	status, err := d.exchangeLocked(operation, subject)
	if err != nil {
		d.conn.Close()
		d.conn = nil
		return err
	}
	switch status {
	case statusOK:
		return nil
	case statusPending:
		return errPending
	default:
		return fmt.Errorf("DPU refused operation %d: status %d", operation, status)
	}
}

func (d *dpuControl) requestFunction(operation uint8, vhca uint16, podUID string) error {
	raw, err := hex.DecodeString(strings.ReplaceAll(podUID, "-", ""))
	if err != nil || len(raw) != 16 {
		return fmt.Errorf("pod UID %q is not a UUID", podUID)
	}
	return d.request(operation, functionUse{Vhca: vhca, PodUID: [16]byte(raw)})
}

// functionReady reports whether a session on the function now registers as the Pod.
func (d *dpuControl) functionReady(vhca uint16, podUID string) error {
	return d.requestFunction(operationFunctionReady, vhca, podUID)
}

// releaseFunction ends the Pod's use of the function; nil once no session remains.
func (d *dpuControl) releaseFunction(vhca uint16, podUID string) error {
	return d.requestFunction(operationFunctionRelease, vhca, podUID)
}

// ping keeps the session inside the DPU's idle bound.
func (d *dpuControl) ping() error {
	return d.request(operationPing, functionUse{})
}
