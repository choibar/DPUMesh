package main

// The DPU's local control session (src/transport/peer/local_control_session.c):
// TLS 1.3 with this node's client certificate, then fixed frames. The server
// speaks first with the session id; every request echoes it with a sequence
// number that only grows.
//
//	request  <B7xQ16s32s>  operation, sequence, session, connection_id
//	response <8s16sQI>     magic, session, sequence, status
//
// FUNCTION_RELEASE and FUNCTION_READY carry the function's vhca (LE u16) and
// the Pod UID's 16 bytes in connection_id.

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	localMagic      = "DMESHLC2"
	opPing          = 1
	opFunctionFree  = 5 // DMESH_LOCAL_FUNCTION_RELEASE
	opFunctionReady = 6 // DMESH_LOCAL_FUNCTION_READY

	statusOK      = 0
	statusInvalid = 1
	statusStale   = 2
	statusPending = 3
)

var errPending = errors.New("pending")

type dpuControl struct {
	address, serverName string
	tlsConfig           *tls.Config

	mu       sync.Mutex
	conn     *tls.Conn
	session  [16]byte
	sequence uint64
}

func newDPUControl(address, serverName, ca, cert, key string) (*dpuControl, error) {
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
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
	return &dpuControl{address: address, serverName: serverName, tlsConfig: &tls.Config{
		Certificates: []tls.Certificate{pair}, RootCAs: pool, ServerName: serverName,
		MinVersion: tls.VersionTLS13,
	}}, nil
}

func (d *dpuControl) connectLocked() error {
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	conn, err := tls.DialWithDialer(dialer, "tcp", d.address, d.tlsConfig)
	if err != nil {
		return err
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var reply [36]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		conn.Close()
		return err
	}
	if string(reply[:8]) != localMagic || binary.LittleEndian.Uint64(reply[24:32]) != 0 ||
		binary.LittleEndian.Uint32(reply[32:36]) != statusOK || allZero(reply[8:24]) {
		conn.Close()
		return errors.New("DPU control session refused")
	}
	d.conn, d.sequence = conn, 0
	copy(d.session[:], reply[8:24])
	return nil
}

func (d *dpuControl) closeLocked() {
	if d.conn != nil {
		d.conn.Close()
		d.conn = nil
	}
}

// request sends one operation and returns nil (OK), errPending, or an error;
// a broken session is reopened on the next call.
func (d *dpuControl) request(op byte, connectionID [32]byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.conn == nil {
		if err := d.connectLocked(); err != nil {
			return fmt.Errorf("DPU control %s: %w", d.address, err)
		}
	}
	d.sequence++
	var frame [64]byte
	frame[0] = op
	binary.LittleEndian.PutUint64(frame[8:16], d.sequence)
	copy(frame[16:32], d.session[:])
	copy(frame[32:64], connectionID[:])
	_ = d.conn.SetDeadline(time.Now().Add(5 * time.Second))
	var reply [36]byte
	if _, err := d.conn.Write(frame[:]); err != nil {
		d.closeLocked()
		return err
	}
	if _, err := io.ReadFull(d.conn, reply[:]); err != nil {
		d.closeLocked()
		return err
	}
	if string(reply[:8]) != localMagic || [16]byte(reply[8:24]) != d.session ||
		binary.LittleEndian.Uint64(reply[24:32]) != d.sequence {
		d.closeLocked()
		return errors.New("DPU control reply does not match the request")
	}
	switch status := binary.LittleEndian.Uint32(reply[32:36]); status {
	case statusOK:
		return nil
	case statusPending:
		return errPending
	default:
		return fmt.Errorf("DPU refused operation %d: status %d", op, status)
	}
}

func functionID(vhca uint16, podUID string) ([32]byte, error) {
	var id [32]byte
	raw, err := hex.DecodeString(strings.ReplaceAll(podUID, "-", ""))
	if err != nil || len(raw) != 16 {
		return id, fmt.Errorf("pod UID %q is not a UUID", podUID)
	}
	binary.LittleEndian.PutUint16(id[0:2], vhca)
	copy(id[2:18], raw)
	return id, nil
}

// Ready reports whether a session on the function now registers as the Pod.
func (d *dpuControl) Ready(vhca uint16, podUID string) error {
	id, err := functionID(vhca, podUID)
	if err != nil {
		return err
	}
	return d.request(opFunctionReady, id)
}

// Release ends the Pod's use of the function; nil once no session remains.
func (d *dpuControl) Release(vhca uint16, podUID string) error {
	id, err := functionID(vhca, podUID)
	if err != nil {
		return err
	}
	return d.request(opFunctionFree, id)
}

// Ping keeps the session inside the DPU's idle bound.
func (d *dpuControl) Ping() error {
	return d.request(opPing, [32]byte{})
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}
