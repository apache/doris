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
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

type options struct {
	host, port, user, query      string
	mode, version, ca, cert, key string
	timeout                      time.Duration
	skipNames                    bool
}

// Accept only the non-interactive subset used by the image entrypoints.
func parse(args []string) (options, error) {
	o := options{host: "127.0.0.1", port: "9030", user: "root"}
	timeout := "10"
	values := map[string]*string{
		"-h": &o.host, "-P": &o.port, "-u": &o.user,
		"-e": &o.query, "--execute": &o.query, "--connect-timeout": &timeout,
		"--ssl-mode": &o.mode, "--tls-version": &o.version,
		"--ssl-ca": &o.ca, "--ssl-cert": &o.cert, "--ssl-key": &o.key,
	}
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		switch arg {
		case "-N", "--skip-column-names":
			o.skipNames = true
			continue
		case "-s", "-B", "--batch":
			continue
		}
		name, val, has := strings.Cut(arg, "=")
		if len(arg) > 2 && arg[0] == '-' && strings.ContainsRune("hPue", rune(arg[1])) {
			name, val, has = arg[:2], arg[2:], true
		}
		dest, ok := values[name]
		if !ok {
			return o, fmt.Errorf("unsupported command-line option")
		}
		if !has {
			if len(args) == 0 {
				return o, fmt.Errorf("missing value for %s", name)
			}
			val, args = args[0], args[1:]
		}
		*dest = val
	}
	seconds, err := strconv.ParseInt(timeout, 10, 32)
	if err != nil || seconds <= 0 {
		return o, fmt.Errorf("invalid connect timeout")
	}
	o.timeout = time.Duration(seconds) * time.Second
	return o, nil
}

func (o options) config() (*mysql.Config, error) {
	cfg := mysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = net.JoinHostPort(o.host, o.port)
	cfg.User = o.user
	cfg.Passwd = os.Getenv("MYSQL_PWD")
	cfg.Timeout = o.timeout
	cfg.ReadTimeout = 15 * time.Second
	cfg.WriteTimeout = 15 * time.Second
	if o.mode == "" && o.version == "" && o.ca == "" && o.cert == "" && o.key == "" {
		cfg.TLSConfig = "preferred"
		return cfg, nil
	}
	if o.mode != "VERIFY_CA" && o.mode != "VERIFY_IDENTITY" {
		return nil, fmt.Errorf("expected VERIFY_CA or VERIFY_IDENTITY")
	}
	tc := &tls.Config{ServerName: o.host, MinVersion: tls.VersionTLS12}
	if o.version != "" {
		if o.version != "TLSv1.2" {
			return nil, fmt.Errorf("unsupported TLS version %q", o.version)
		}
		tc.MaxVersion = tls.VersionTLS12
	}
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(o.ca)
	if err != nil {
		return nil, err
	}
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("no CA certificates in %s", o.ca)
	}
	tc.RootCAs = roots
	if o.mode == "VERIFY_CA" {
		// MySQL VERIFY_CA validates the server chain without matching its hostname.
		tc.InsecureSkipVerify = true
		tc.VerifyConnection = func(cs tls.ConnectionState) error {
			intermediates := x509.NewCertPool()
			for _, cert := range cs.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			_, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates})
			return err
		}
	}
	if o.cert != "" || o.key != "" {
		cert, err := tls.LoadX509KeyPair(o.cert, o.key)
		if err != nil {
			return nil, err
		}
		tc.Certificates = []tls.Certificate{cert}
	}
	cfg.TLS = tc
	return cfg, nil
}

var batchEscape = strings.NewReplacer("\\", "\\\\", "\x00", "\\0", "\n", "\\n", "\t", "\\t")

func run(args []string, stdin io.Reader, stdout io.Writer) error {
	o, err := parse(args)
	if err != nil {
		return err
	}
	if o.query == "" {
		query, err := io.ReadAll(stdin)
		if err != nil {
			return err
		}
		o.query = string(query)
	}
	cfg, err := o.config()
	if err != nil {
		return err
	}
	driver, err := mysql.NewConnector(cfg)
	if err != nil {
		return err
	}
	db := sql.OpenDB(driver)
	defer db.Close()
	connect, cancelConnect := context.WithTimeout(context.Background(), o.timeout)
	conn, err := db.Conn(connect)
	cancelConnect()
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rows, err := conn.QueryContext(ctx, o.query)
	if err != nil {
		return err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	out := bufio.NewWriter(stdout)
	if !o.skipNames && len(cols) > 0 {
		fmt.Fprintln(out, strings.Join(cols, "\t"))
	}
	values := make([]sql.NullString, len(cols))
	targets := make([]any, len(cols))
	for i := range values {
		targets[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(targets...); err != nil {
			return err
		}
		for i, v := range values {
			if i > 0 {
				out.WriteByte('\t')
			}
			if v.Valid {
				out.WriteString(batchEscape.Replace(v.String))
			} else {
				out.WriteString("NULL")
			}
		}
		out.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return out.Flush()
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
