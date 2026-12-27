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

package org.apache.doris.plugin.dialect;

import org.apache.doris.common.Config;

import com.google.common.base.Strings;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import lombok.Data;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Type;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Collection;
import java.util.Objects;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

/**
 * This class is used to convert sql with different dialects using sql convertor service.
 * The sql convertor service is a http service which is used to convert sql.
 */
public class HttpDialectUtils {
    private static final Logger LOG = LogManager.getLogger(HttpDialectUtils.class);

    private static class SslFactoryHolder {
        final String certPath;
        final String password;
        final String type;
        final long lastModified;
        final SSLSocketFactory sslSocketFactory;

        SslFactoryHolder(String certPath, String password, String type, long lastModified,
                SSLSocketFactory sslSocketFactory) {
            this.certPath = certPath;
            this.password = password;
            this.type = type;
            this.lastModified = lastModified;
            this.sslSocketFactory = sslSocketFactory;
        }
    }

    private static volatile SslFactoryHolder cachedSslFactoryHolder = null;

    public static void clearSslSocketFactoryCache() {
        cachedSslFactoryHolder = null;
    }

    public static SSLSocketFactory getCustomSslSocketFactory() throws Exception {
        String certPath = Config.sql_converter_ca_cert_path;
        if (Strings.isNullOrEmpty(certPath) || certPath.trim().isEmpty()) {
            return null;
        }
        certPath = certPath.trim();
        File certFile = new File(certPath);
        if (!certFile.exists() || !certFile.isFile()) {
            throw new IllegalArgumentException("Custom CA cert file for SQL converter does not exist: " + certPath);
        }

        String password = Config.sql_converter_trust_store_password;
        String type = Config.sql_converter_trust_store_type;
        long lastModified = certFile.lastModified();

        SslFactoryHolder holder = cachedSslFactoryHolder;
        if (holder != null
                && Objects.equals(holder.certPath, certPath)
                && Objects.equals(holder.password, password)
                && Objects.equals(holder.type, type)
                && holder.lastModified == lastModified) {
            return holder.sslSocketFactory;
        }

        synchronized (HttpDialectUtils.class) {
            holder = cachedSslFactoryHolder;
            if (holder != null
                    && Objects.equals(holder.certPath, certPath)
                    && Objects.equals(holder.password, password)
                    && Objects.equals(holder.type, type)
                    && holder.lastModified == lastModified) {
                return holder.sslSocketFactory;
            }

            SSLSocketFactory sslSocketFactory = buildSslSocketFactory(certFile, password, type);
            cachedSslFactoryHolder = new SslFactoryHolder(certPath, password, type, lastModified, sslSocketFactory);
            return sslSocketFactory;
        }
    }

    private static SSLSocketFactory buildSslSocketFactory(File certFile, String password, String type)
            throws Exception {
        TrustManagerFactory defaultTmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        defaultTmf.init((KeyStore) null);
        X509TrustManager defaultTm = getX509TrustManager(defaultTmf);

        KeyStore customKs = loadCustomKeyStore(certFile, password, type);
        TrustManagerFactory customTmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        customTmf.init(customKs);
        X509TrustManager customTm = getX509TrustManager(customTmf);

        X509TrustManager compositeTm = new X509TrustManager() {
            @Override
            public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
                try {
                    if (customTm != null) {
                        customTm.checkClientTrusted(chain, authType);
                        return;
                    }
                } catch (CertificateException e) {
                    if (defaultTm != null) {
                        defaultTm.checkClientTrusted(chain, authType);
                        return;
                    }
                    throw e;
                }
                if (defaultTm != null) {
                    defaultTm.checkClientTrusted(chain, authType);
                }
            }

            @Override
            public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
                try {
                    if (customTm != null) {
                        customTm.checkServerTrusted(chain, authType);
                        return;
                    }
                } catch (CertificateException e) {
                    if (defaultTm != null) {
                        defaultTm.checkServerTrusted(chain, authType);
                        return;
                    }
                    throw e;
                }
                if (defaultTm != null) {
                    defaultTm.checkServerTrusted(chain, authType);
                }
            }

            @Override
            public X509Certificate[] getAcceptedIssuers() {
                X509Certificate[] customIssuers = customTm != null ? customTm.getAcceptedIssuers()
                        : new X509Certificate[0];
                X509Certificate[] defaultIssuers = defaultTm != null ? defaultTm.getAcceptedIssuers()
                        : new X509Certificate[0];
                X509Certificate[] combined = new X509Certificate[customIssuers.length + defaultIssuers.length];
                System.arraycopy(customIssuers, 0, combined, 0, customIssuers.length);
                System.arraycopy(defaultIssuers, 0, combined, customIssuers.length, defaultIssuers.length);
                return combined;
            }
        };

        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(null, new TrustManager[] {compositeTm}, null);
        return sslContext.getSocketFactory();
    }

    private static X509TrustManager getX509TrustManager(TrustManagerFactory tmf) {
        for (TrustManager tm : tmf.getTrustManagers()) {
            if (tm instanceof X509TrustManager) {
                return (X509TrustManager) tm;
            }
        }
        return null;
    }

    private static KeyStore loadCustomKeyStore(File certFile, String password, String type) throws Exception {
        char[] pwdChars = (password != null && !password.isEmpty()) ? password.toCharArray() : null;

        if (!Strings.isNullOrEmpty(type) && !type.trim().isEmpty()) {
            KeyStore ks = KeyStore.getInstance(type.trim());
            try (InputStream in = Files.newInputStream(certFile.toPath())) {
                ks.load(in, pwdChars);
            }
            return ks;
        }

        // Auto-detect: first try parsing as PEM/X.509 certificate(s)
        try (InputStream in = Files.newInputStream(certFile.toPath())) {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> certs = cf.generateCertificates(in);
            if (certs != null && !certs.isEmpty()) {
                KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
                ks.load(null, null);
                int idx = 0;
                for (Certificate cert : certs) {
                    ks.setCertificateEntry("sql-converter-ca-" + (idx++), cert);
                }
                return ks;
            }
        } catch (Exception e) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Could not parse {} as X.509 certificates, falling back to KeyStore: {}",
                        certFile.getPath(), e.getMessage());
            }
        }

        // If not X.509 certificates, try PKCS12 and then JKS
        try {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(certFile.toPath())) {
                ks.load(in, pwdChars);
            }
            return ks;
        } catch (Exception e1) {
            KeyStore ks = KeyStore.getInstance("JKS");
            try (InputStream in = Files.newInputStream(certFile.toPath())) {
                ks.load(in, pwdChars);
            }
            return ks;
        }
    }

    public static String convertSql(String targetURL, String originStmt, String dialect,
            String[] features, String config) {
        ConvertRequest convertRequest = new ConvertRequest(originStmt, dialect, features, config);

        HttpURLConnection connection = null;
        try {
            URL url = new URL(targetURL);
            connection = (HttpURLConnection) url.openConnection();
            if (connection instanceof HttpsURLConnection) {
                SSLSocketFactory sslSocketFactory = getCustomSslSocketFactory();
                if (sslSocketFactory != null) {
                    ((HttpsURLConnection) connection).setSSLSocketFactory(sslSocketFactory);
                }
            }
            connection.setRequestMethod("POST");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setUseCaches(false);
            connection.setDoOutput(true);

            String requestStr = convertRequest.toJson();
            try (OutputStream outputStream = connection.getOutputStream()) {
                outputStream.write(requestStr.getBytes(StandardCharsets.UTF_8));
            }

            int responseCode = connection.getResponseCode();
            if (LOG.isDebugEnabled()) {
                LOG.debug("POST Response Code: {}, post data: {}", responseCode, requestStr);
            }

            if (responseCode == HttpURLConnection.HTTP_OK) {
                try (InputStreamReader inputStreamReader
                        = new InputStreamReader(connection.getInputStream(), StandardCharsets.UTF_8);
                        BufferedReader in = new BufferedReader(inputStreamReader)) {
                    String inputLine;
                    StringBuilder response = new StringBuilder();

                    while ((inputLine = in.readLine()) != null) {
                        response.append(inputLine);
                    }

                    Type type = new TypeToken<ConvertResponse>() {
                    }.getType();
                    ConvertResponse result = new Gson().fromJson(response.toString(), type);
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("convert response: {}", result);
                    }
                    if (result.code == 0) {
                        if (!"v1".equals(result.version)) {
                            LOG.warn("failed to convert sql, response version is not v1: {}", result.version);
                            return originStmt;
                        }
                        return result.data;
                    } else {
                        LOG.warn("failed to convert sql, response: {}", result);
                        return originStmt;
                    }
                }
            } else {
                LOG.warn("failed to convert sql, response code: {}", responseCode);
                return originStmt;
            }
        } catch (Exception e) {
            LOG.warn("failed to convert sql", e);
            return originStmt;
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    @Data
    private static class ConvertRequest {
        private String version;    // CHECKSTYLE IGNORE THIS LINE
        private String sql_query;   // CHECKSTYLE IGNORE THIS LINE
        private String from;    // CHECKSTYLE IGNORE THIS LINE
        private String to;   // CHECKSTYLE IGNORE THIS LINE
        private String source;  // CHECKSTYLE IGNORE THIS LINE
        private String case_sensitive;  // CHECKSTYLE IGNORE THIS LINE
        private String[] enable_sql_convertor_features; // CHECKSTYLE IGNORE THIS LINE
        private String config; // CHECKSTYLE IGNORE THIS LINE

        public ConvertRequest(String originStmt, String dialect, String[] features, String config) {
            this.version = "v1";
            this.sql_query = originStmt;
            this.from = dialect;
            this.to = "doris";
            this.source = "text";
            this.case_sensitive = "0";
            this.enable_sql_convertor_features = features;
            this.config = config;
        }

        public String toJson() {
            return new Gson().toJson(this);
        }
    }

    @Data
    private static class ConvertResponse {
        private String version;    // CHECKSTYLE IGNORE THIS LINE
        private String data;    // CHECKSTYLE IGNORE THIS LINE
        private int code;   // CHECKSTYLE IGNORE THIS LINE
        private String message; // CHECKSTYLE IGNORE THIS LINE

        public String toJson() {
            return new Gson().toJson(this);
        }

        @Override
        public String toString() {
            return toJson();
        }
    }
}
