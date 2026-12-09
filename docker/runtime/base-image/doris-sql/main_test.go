// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type identity struct {
	cert              *x509.Certificate
	key               *ecdsa.PrivateKey
	certFile, keyFile string
	pair              tls.Certificate
}

func issue(t *testing.T, parent *identity, usage x509.ExtKeyUsage) *identity {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "fixture"}, DNSNames: []string{"different.example"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
	signer, signingKey := cert, key
	if parent == nil {
		cert.IsCA = true
		cert.BasicConstraintsValid = true
		cert.KeyUsage |= x509.KeyUsageCertSign
	} else {
		signer, signingKey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, signer, &key.PublicKey, signingKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	id := &identity{cert: cert, key: key, certFile: filepath.Join(dir, "cert.pem"), keyFile: filepath.Join(dir, "key.pem")}
	for path, block := range map[string]*pem.Block{id.certFile: {Type: "CERTIFICATE", Bytes: der}, id.keyFile: {Type: "EC PRIVATE KEY", Bytes: keyDER}} {
		if err := os.WriteFile(path, pem.EncodeToMemory(block), 0600); err != nil {
			t.Fatal(err)
		}
	}
	id.pair, err = tls.LoadX509KeyPair(id.certFile, id.keyFile)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

type wire struct {
	net.Conn
	seq byte
}

func (w *wire) write(data []byte) error {
	header := []byte{byte(len(data)), 0, 0, w.seq}
	w.seq++
	_, err := w.Write(append(header, data...))
	return err
}
func (w *wire) read() ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(w, header[:]); err != nil {
		return nil, err
	}
	if header[3] != w.seq {
		return nil, fmt.Errorf("packet %d, want %d", header[3], w.seq)
	}
	w.seq++
	body := make([]byte, uint32(header[0])|uint32(header[1])<<8|uint32(header[2])<<16)
	_, err := io.ReadFull(w, body)
	return body, err
}

const probe = "SHOW FRONTENDS;"
const ddl = "ALTER SYSTEM ADD FOLLOWER 'fe:9010';"
const scramble = "12345678abcdefghijkl"
const password = " p'@:/? &*\\$ "

// Serve one MySQL protocol 4.1 connection. Require that the first command
// after authentication is the requested SQL and the next command is QUIT.
func serve(conn net.Conn, tc *tls.Config, query string, sqlError bool) error {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	w := wire{Conn: conn}
	caps := uint32(1 | 1<<9 | 1<<15 | 1<<19)
	if tc != nil {
		caps |= 1 << 11
	}
	hello := append([]byte("\x0a8.0\x00\x01\x00\x00\x00"), scramble[:8]...)
	hello = append(hello, 0, byte(caps), byte(caps>>8), 45, 2, 0, byte(caps>>16), 0, 21)
	hello = append(hello, make([]byte, 10)...)
	hello = append(hello, scramble[8:]...)
	hello = append(hello, "\x00mysql_native_password\x00"...)
	if err := w.write(hello); err != nil {
		return err
	}
	if tc != nil {
		req, err := w.read()
		if err != nil {
			return err
		}
		if len(req) != 32 || binary.LittleEndian.Uint32(req)&(1<<11) == 0 {
			return fmt.Errorf("missing SSL request")
		}
		secure := tls.Server(conn, tc)
		if err := secure.Handshake(); err != nil {
			return err
		}
		w.Conn = secure
	}
	auth, err := w.read()
	if err != nil {
		return err
	}
	// mysql_native_password = SHA1(password) XOR SHA1(scramble + SHA1(SHA1(password))).
	first := sha1.Sum([]byte(password))
	second := sha1.Sum(first[:])
	token := sha1.Sum(append([]byte(scramble), second[:]...))
	for i := range token {
		token[i] ^= first[i]
	}
	expected := append([]byte("root\x00\x14"), token[:]...)
	if len(auth) < 32 || !bytes.HasPrefix(auth[32:], expected) {
		return fmt.Errorf("unexpected authentication response")
	}
	if binary.LittleEndian.Uint32(auth)&(1<<16) != 0 {
		return fmt.Errorf("multi-statements enabled")
	}
	if err := w.write([]byte{0, 0, 0, 2, 0, 0, 0}); err != nil {
		return err
	}
	w.seq = 0
	cmd, err := w.read()
	if err != nil {
		return err
	}
	if string(cmd) != "\x03"+query {
		return fmt.Errorf("unexpected command %q", cmd)
	}
	var packets [][]byte
	if sqlError {
		packets = [][]byte{[]byte("\xff\x15\x04#28000Access denied")}
	} else if query == ddl {
		packets = [][]byte{{0, 0, 0, 2, 0, 0, 0}}
	} else {
		packets = append(packets, []byte{2})
		for _, name := range []string{"Host", "Port"} {
			field := []byte{3, 'd', 'e', 'f', 0, 0, 0, byte(len(name))}
			field = append(field, name...)
			field = append(field, 0, 12, 45, 0, 255, 0, 0, 0, 253, 0, 0, 0, 0, 0)
			packets = append(packets, field)
		}
		eof := []byte{254, 0, 0, 2, 0}
		packets = append(packets, eof, []byte{4, 'f', 'e', '\t', '1', 251}, eof)
	}
	for _, p := range packets {
		if err := w.write(p); err != nil {
			return err
		}
	}
	w.seq = 0
	quit, err := w.read()
	if err != nil {
		return err
	}
	if !bytes.Equal(quit, []byte{1}) {
		return fmt.Errorf("unexpected command after query")
	}
	return nil
}

func TestProbe(t *testing.T) {
	t.Setenv("MYSQL_PWD", password)
	ca := issue(t, nil, x509.ExtKeyUsageAny)
	wrong := issue(t, nil, x509.ExtKeyUsageAny)
	server := issue(t, ca, x509.ExtKeyUsageServerAuth)
	client := issue(t, ca, x509.ExtKeyUsageClientAuth)
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	for _, name := range []string{"headers", "skip", "long skip", "DDL on stdin", "sql error", "verify CA", "wrong CA", "verify identity", "TLS 1.3 only", "TLS 1.1 only", "mutual TLS", "missing client cert"} {
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			host, port, _ := net.SplitHostPort(listener.Addr().String())
			args := []string{"-h" + host, "-P", port, "-uroot", "--batch", "-e", probe}
			query := probe
			var stdin strings.Reader
			var tc *tls.Config
			var wantErr string
			want := "Host\tPort\nfe\\t1\tNULL\n"
			switch name {
			case "DDL on stdin":
				query = ddl
				stdin.Reset(ddl)
				args = args[:len(args)-2]
				want = ""
			case "headers":
			case "skip":
				args = append(args, "-N")
				want = "fe\\t1\tNULL\n"
			case "long skip":
				args = append(args, "--skip-column-names", "-B", "-s")
				want = "fe\\t1\tNULL\n"
			case "sql error":
				wantErr = "1045 (28000)"
			default:
				tc = &tls.Config{Certificates: []tls.Certificate{server.pair}}
				mode, cert := "VERIFY_CA", ca.certFile
				switch name {
				case "wrong CA":
					cert = wrong.certFile
					wantErr = "unknown authority"
				case "verify identity":
					mode = "VERIFY_IDENTITY"
					wantErr = "IP SAN"
				case "TLS 1.3 only":
					tc.MinVersion = tls.VersionTLS13
					wantErr = "protocol version"
				case "TLS 1.1 only":
					tc.MaxVersion = tls.VersionTLS11
					wantErr = "protocol version"
				case "mutual TLS", "missing client cert":
					tc.ClientAuth = tls.RequireAndVerifyClientCert
					tc.ClientCAs = roots
					if name == "mutual TLS" {
						args = append(args, "--ssl-cert="+client.certFile, "--ssl-key="+client.keyFile)
					} else {
						wantErr = "remote error: tls:"
					}
				}
				args = append(args, "--ssl-mode="+mode, "--ssl-ca="+cert, "--tls-version=TLSv1.2")
			}
			done := make(chan error, 1)
			go func() {
				c, err := listener.Accept()
				if err == nil {
					err = serve(c, tc, query, name == "sql error")
				}
				done <- err
			}()
			var buf bytes.Buffer
			err = run(args, &stdin, &buf)
			listener.Close()
			serverErr := <-done
			if wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), wantErr) || buf.Len() != 0 {
					t.Fatalf("error=%v, stdout=%q, server=%v", err, buf.String(), serverErr)
				}
				if name == "sql error" && serverErr != nil {
					t.Fatal(serverErr)
				}
				return
			}
			if err != nil || serverErr != nil || buf.String() != want {
				t.Fatalf("error=%v, server=%v, stdout=%q", err, serverErr, buf.String())
			}
		})
	}
}

func TestConnectTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	host, port, _ := net.SplitHostPort(listener.Addr().String())
	// The socket accepts connections, but the server never sends a greeting.
	start := time.Now()
	err = run([]string{"--connect-timeout=1", "-h", host, "-P" + port, "--execute", probe}, nil, io.Discard)
	if elapsed := time.Since(start); err == nil || elapsed < 900*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("elapsed=%s err=%v", elapsed, err)
	}
}
