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
//
// This file is copy from selectdb-core.
package org.apache.doris.regression.util

import org.apache.http.client.methods.CloseableHttpResponse
import org.apache.http.client.methods.HttpPost
import org.apache.http.entity.StringEntity
import org.apache.http.impl.client.CloseableHttpClient
import org.apache.http.impl.client.HttpClients
import org.apache.http.util.EntityUtils
import org.junit.Assert
import org.slf4j.Logger
import org.slf4j.LoggerFactory

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.util.logging.Slf4j

import java.nio.charset.Charset

import javax.net.ssl.*
import java.security.KeyStore
import java.security.SecureRandom
import java.security.cert.X509Certificate

import org.apache.doris.regression.suite.SuiteContext

@Slf4j
class Http {

    final static Logger logger = LoggerFactory.getLogger(this.class)

    static String opsHttpToken = ''
    static Boolean enableTls = false
    static String tlsVerifyMode = "strict"
    static String trustStorePath = null
    static String trustStorePassword = null
    static String trustStoreType = null
    static String keyStorePath = null
    static String keyStorePassword = null
    static String keyStoreType = null

    static void configure(Boolean enableTLS=false, String mode = "strict", 
                          String caPath = null, String caPassword = null, String caStoreType = null,  
                          String keyPath = null, String keyPassword = null, String keystoreType = null) {
        enableTls = enableTLS
        tlsVerifyMode = mode
        trustStorePath = caPath
        trustStorePassword = caPassword
        trustStoreType = caStoreType
        keyStorePath = keyPath
        keyStorePassword = keyPassword
        keyStoreType = keystoreType
        if (!enableTls) {
            return
        }
        initSSLContext()
    }

    private static void initSSLContext() {
        SSLContext sslContext = SSLContext.getInstance("TLS")
        def trustManagers = null
        def keyManagers = null
        if (tlsVerifyMode == "none") {
            // 跳过证书校验
            trustManagers = [ [ checkClientTrusted: { c, a -> },
                                checkServerTrusted: { c, a -> },
                                getAcceptedIssuers: { [] as X509Certificate[] } ] as X509TrustManager ] as TrustManager[]
        } else {
            def trustStore = KeyStore.getInstance(trustStoreType)
            trustStore.load(new FileInputStream(trustStorePath), trustStorePassword.toCharArray())
            def tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
            tmf.init(trustStore)
            trustManagers = tmf.trustManagers

            if(tlsVerifyMode == "strict" && keyStorePath) {
                def keyStore = KeyStore.getInstance(keyStoreType)
                keyStore.load(new FileInputStream(keyStorePath), keyStorePassword.toCharArray())
                def kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
                kmf.init(keyStore, keyStorePassword.toCharArray())
                keyManagers = kmf.keyManagers
            }
        }
        sslContext.init(keyManagers, trustManagers, new SecureRandom())
        HttpsURLConnection.setDefaultSSLSocketFactory(sslContext.socketFactory)

        if (tlsVerifyMode == 'none') {
            // 关闭 Hostname 验证
            HttpsURLConnection.setDefaultHostnameVerifier({ hostname, session -> true })
        }
    }

    static void checkHttpResult(Object result, NodeType type) {
        if (type == NodeType.FE) {
            assert result.code == 0 : result.toString()
        } else if (type == NodeType.BE) {
            assert result.status == 'OK' : result.toString()
        }
    }

    static String basicAuthorization(String user, String password) {
        String credentials = "${user}:${password ?: ''}"
        return 'Basic ' + credentials.getBytes('UTF-8').encodeBase64().toString()
    }

    // Keep operations request policy separate from data, external and authentication-test requests.
    @groovy.transform.TupleConstructor
    static class OpsRequest {
        final String url
        final String user
        final String password

        URLConnection openConnection() {
            def conn = Http.openConnection(url)
            if (user) {
                conn.setRequestProperty('Authorization', Http.basicAuthorization(user, password))
            }
            return conn
        }
    }

    // Shared endpoints keep their original credentials even when the suite uses an operations token.
    private static final List<String> SHARED_HTTP_PATHS = [
            '/api/compaction/show', '/pprof/symbol', '/api/show_config', '/api/_set_config',
            '/api/profile/text', '/api/fe_version_info', '/api/show_proc', '/rest/v2/api/cluster_overview',
            '/rest/v2/manager/node/set_config/fe', '/rest/v2/manager/node/set_config/be',
            '/rest/v2/manager/cluster/cluster_info/conn_info',
            '/rest/v2/manager/cluster/compute_group_info/conn_info',
            '/rest/v2/manager/compute_group/cluster_info/conn_info',
            '/rest/v2/manager/compute_group/compute_group_info/conn_info'
    ]

    static OpsRequest opsRequest(String url, String user = '', String password = '') {
        String path = url.split('[?#]', 2)[0].replaceAll(/\/+$/, '')
        if (!opsHttpToken || path.contains('/api/meta/') || SHARED_HTTP_PATHS.any { path.endsWith(it) }) {
            return new OpsRequest(url, user ?: '', password ?: '')
        }
        // Preserve the caller's encoded query and never combine a token with Basic credentials.
        if (!(url =~ /[?&]token=/)) {
            String separator = url.contains('?') ? '&' : '?'
            url += separator + 'token=' + URLEncoder.encode(opsHttpToken, 'UTF-8')
        }
        return new OpsRequest(url, '', '')
    }

    static String redactOpsToken(String url) {
        return url.replaceAll(/([?&]token=)[^&#]*/, '$1******')
    }

    static URLConnection openConnection(String url) {
        if (enableTls && url.startsWith('http://')) {
            url = 'https://' + url.substring('http://'.length())
        }
        return new URL(url).openConnection()
    }

    static Object GET(url, isJson = false, printText = true) {
        return GET(url, isJson, printText, 'root', '')
    }

    static Object GET(url, isJson, printText, String user, String password) {
        def conn = openConnection(url)
        conn.setRequestProperty('Authorization', basicAuthorization(user, password))
        return readGet(conn, isJson, printText)
    }

    static Object opsGet(String url, boolean isJson = false, boolean printText = true,
                         String user = 'root', String password = '') {
        return readGet(opsRequest(url, user, password).openConnection(), isJson, printText)
    }

    private static Object readGet(URLConnection conn, boolean isJson, boolean printText) {
        conn.setRequestMethod('GET')
        def url = redactOpsToken(conn.getURL().toString())
        def code = conn.responseCode
        def text = conn.inputStream.withCloseable { it.getText('UTF-8') }
        if (printText) {
            logger.info("http get url=${url}, isJson=${isJson}, response code=${code}, text=${text}")
        } else {
            logger.info("http get url=${url}, isJson=${isJson}, response code=${code}")
        }
        Assert.assertEquals(200, code)
        if (isJson) {
            def json = new JsonSlurper()
            def result = json.parseText(text)
            return result
        } else {
            return text
        }
    }

    static Object POST(url, data = null, isJson = false) {
        return POST(url, data, isJson, 'root', '')
    }

    static Object POST(url, data, isJson, String user, String password) {
        if (enableTls) {
            url = url.replace("http://", "https://")
        }
        def conn = new URL(url).openConnection()
        conn.setRequestMethod('POST')
        conn.setRequestProperty('Authorization', basicAuthorization(user, password))
        if (data) {
            if (isJson) {
                conn.setRequestProperty('Content-Type', 'application/json')
                data = JsonOutput.toJson(data)
            }
            // Output request parameters
            conn.doOutput = true
            def writer = new OutputStreamWriter(conn.outputStream)
            writer.write(data)
            writer.flush()
            writer.close()
        }
        def code = conn.responseCode
        def text = conn.content.text
        logger.info("http post url=${url}, data=${data}, isJson=${isJson}, response code=${code}, text=${text}")
        Assert.assertEquals(200, code)
        if (isJson) {
            def json = new JsonSlurper()
            def result = json.parseText(text)
            return result
        } else {
            return text
        }
    }

    public static String httpJson(int ms, String url, String json) throws Exception{
        String err = '00', line = null
        StringBuilder sb = new StringBuilder()
        HttpURLConnection conn = null
        BufferedWriter out = null
        BufferedReader inB = null
        try {
            if (enableTls) {
                url = url.replace("http://", "https://")
            }
            conn = (HttpURLConnection) (new URL(url.replaceAll('／','/'))).openConnection()
            conn.setRequestMethod('POST')
            conn.setDoOutput(true)
            conn.setDoInput(true)
            conn.setUseCaches(false)
            conn.setConnectTimeout(ms)
            conn.setReadTimeout(ms)
            conn.setRequestProperty('Content-Type', 'application/json;charset=utf-8')
            conn.connect()
            out = new BufferedWriter(new OutputStreamWriter(conn.getOutputStream(), 'utf-8'))
            out.write(new String(json.getBytes(), 'utf-8'))
            out.flush()
            int code = conn.getResponseCode()
            if (conn.getResponseCode() == 200) {
                inB = new BufferedReader(new InputStreamReader(conn.getInputStream(), 'UTF-8'))
                while ((line = inB.readLine()) != null) {
                    sb.append(line)
                }
            }
        } catch (Exception ex) {
            err = ex.getMessage()
        }
        try { if (out != null) { out.close() } } catch (Exception ex) { }
        try { if (inB != null) { inB.close() } } catch (Exception ex) { }
        try { if (conn != null) { conn.disconnect() } } catch (Exception ex) { }
        if (!err.equals('00')) { throw new Exception(err) }
        return sb.toString()
    }

    public static String sendPost(String url, String param) {
        OutputStreamWriter out = null
        BufferedReader inB = null
        StringBuilder result = new StringBuilder('')
        try {
            if (enableTls) {
                url = url.replace("http://", "https://")
            }
            URL realUrl = new URL(url)
            URLConnection conn = realUrl.openConnection()
            conn.setRequestProperty('Content-Type', 'application/json;charset=UTF-8')
            conn.setRequestProperty('accept', '*/*')
            conn.setDoOutput(true)
            conn.setDoInput(true)
            out = new OutputStreamWriter(conn.getOutputStream(), 'UTF-8')
            out.write(param)
            out.flush()
            inB = new BufferedReader(new InputStreamReader(conn.getInputStream(), 'UTF-8'))
            String line
            while ((line = inB.readLine()) != null) {
                result.append(line)
            }
        } catch (Exception e) {
            System.out.println('post exception' + e)
            e.printStackTrace()
        } finally {
            if (out != null) { try { out.close() } catch (Exception ex) { } }
            if (inB != null) { try { inB.close() } catch (Exception ex) { } }
        }
        return result.toString()
    }

    public static String httpPostJson(String url, String json) throws Exception{
        String data = ''
        CloseableHttpClient httpClient = null
        CloseableHttpResponse response = null
        try {
            if (enableTls) {
                url = url.replace("http://", "https://")
            }
            httpClient = HttpClients.createDefault()
            HttpPost httppost = new HttpPost(url)
            httppost.setHeader('Content-Type', 'application/json;charset=UTF-8')
            StringEntity se = new StringEntity(json, Charset.forName('UTF-8'))
            se.setContentType('text/json')
            se.setContentEncoding('UTF-8')
            httppost.setEntity(se)
            response = httpClient.execute(httppost)
            int code = response.getStatusLine().getStatusCode()
            System.out.println('res statusCode:' + code)
            data = EntityUtils.toString(response.getEntity(), 'utf-8')
            EntityUtils.consume(response.getEntity())
        } catch (Exception e) {
            e.printStackTrace()
        } finally {
            if (response != null) { try { response.close() } catch (IOException e) { } }
            if (httpClient != null) { try { httpClient.close() } catch (IOException e) { } }
        }
        return data
    }

}
