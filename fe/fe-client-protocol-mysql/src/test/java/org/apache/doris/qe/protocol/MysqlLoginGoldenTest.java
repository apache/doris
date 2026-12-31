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

package org.apache.doris.qe.protocol;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.auth.certificate.CertificateAuthDecision;
import org.apache.doris.auth.certificate.CertificateRuntimeAuthService;
import org.apache.doris.auth.certificate.ForwardedCertificateInfo;
import org.apache.doris.auth.certificate.TestCertificateRuntimeAuthService;
import org.apache.doris.authentication.AuthenticationException;
import org.apache.doris.authentication.AuthenticationFailureType;
import org.apache.doris.authentication.AuthenticationIntegration;
import org.apache.doris.authentication.AuthenticationIntegrationRuntime;
import org.apache.doris.authentication.AuthenticationRequest;
import org.apache.doris.authentication.AuthenticationResult;
import org.apache.doris.authentication.BasicPrincipal;
import org.apache.doris.authentication.CredentialType;
import org.apache.doris.authentication.handler.AuthenticationPluginManager;
import org.apache.doris.authentication.spi.AuthenticationPlugin;
import org.apache.doris.authentication.spi.AuthenticationPluginFactory;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.mysql.AcceptListener;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlCapability.Flag;
import org.apache.doris.mysql.authenticate.Authenticator;
import org.apache.doris.mysql.authenticate.AuthenticatorManager;
import org.apache.doris.mysql.authenticate.DefaultAuthenticator;
import org.apache.doris.mysql.authenticate.ldap.LdapAuthenticator;
import org.apache.doris.mysql.authenticate.ldap.LdapManager;
import org.apache.doris.mysql.authenticate.plugin.AuthenticationPluginAuthenticator;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.protocol.MysqlConnectProcessor;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.base.Strings;
import com.google.common.primitives.Bytes;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.xnio.StreamConnection;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.security.cert.X509Certificate;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Base64;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.crypto.Cipher;

/**
 * Logs in over the MySQL protocol and compares the whole conversation with a golden file: every packet of the server
 * with its sequence id, what the client answers, and the session that comes out of it.
 *
 * <p>The client is a script. The connection goes through {@link AcceptListener} and {@link MysqlConnectProcessor} as
 * one from a socket does; only the socket is missing, and with it the TLS handshake: a connection over TLS is one that
 * says so. The accounts are in the FE that runs in this process. The LDAP server and the plugins that check a token are
 * fakes, and write down what they are asked.
 *
 * <p>The golden file has the packets as text. No byte gets lost: a packet that is not exactly what its text stands for
 * is written in hexadecimal, and so is the first greeting. The nonce of the server and its RSA key differ from
 * connection to connection, or from run to run. The file only says that they are where they belong; that they are
 * right shows in the logins that succeed with them.
 */
public class MysqlLoginGoldenTest extends TestWithFeService {
    private static final String GOLDEN_FILE = "mysql-logins.txt";
    private static final String DB_NAME = "golden_login_db";
    private static final String CLIENT_IP = "192.0.2.10";
    private static final int CONNECTION_ID = 7;

    private static final String NATIVE = "mysql_native_password";
    private static final String SHA2 = "caching_sha2_password";
    private static final String CLEAR = "mysql_clear_password";
    private static final String OIDC = "authentication_openid_connect_client";
    private static final String OAEP = "RSA/ECB/OAEPWithSHA-1AndMGF1Padding";
    private static final String PKCS1 = "RSA/ECB/PKCS1Padding";

    // What every account, the LDAP server and the plugins accept.
    private static final String RIGHT = "right";
    private static final String WRONG = "wrong";
    private static final String TOKEN = "eyJ-golden";
    // The password that makes the LDAP server and the plugins fail.
    private static final String UNREACHABLE = "unreachable";
    private static final byte[] PROXY_NONCE = "proxy-nonce-20-bytes".getBytes(StandardCharsets.US_ASCII);
    private static final String FORWARDED = "PROXY TCP4 198.51.100.4 192.0.2.2 40000 9030\r\n";

    // Connector/J and libmysqlclient, without a database and connection attributes.
    private static final int CLIENT_FLAGS = MysqlCapability.DEFAULT_CAPABILITY.getFlags()
            & ~Flag.CLIENT_CONNECT_WITH_DB.getFlagBit() & ~Flag.CLIENT_CONNECT_ATTRS.getFlagBit();

    private final StringBuilder transcript = new StringBuilder();
    private final AuthenticationPluginManager plugins = new AuthenticationPluginManager();
    private final LdapManager ldap = Mockito.mock(LdapManager.class);
    private LoginChannel current;
    private byte[] firstGreeting;
    private PublicKey serverKey;

    private Authenticator originalAuthenticator;
    private LdapManager originalLdap;
    private AuthenticationIntegrationRuntime originalRuntime;

    @Override
    protected void runBeforeAll() throws Exception {
        Auth auth = Env.getCurrentEnv().getAuth();
        originalAuthenticator = Deencapsulation.getField(Env.getCurrentEnv().getAuthenticatorManager(),
                "authTypeAuthenticator");
        originalLdap = auth.getLdapManager();
        originalRuntime = Env.getCurrentEnv().getAuthenticationIntegrationRuntime();
        plugins.registerFactory(plugin("ldap", CredentialType.CLEAR_TEXT_PASSWORD));
        plugins.registerFactory(plugin("aws_iam", CredentialType.CLEAR_TEXT_PASSWORD));
        plugins.registerFactory(plugin("oidc", CredentialType.OAUTH_TOKEN));
        plugins.registerFactory(plugin("token", CredentialType.OAUTH_TOKEN));
        plugins.registerFactory(plugin("native", CredentialType.MYSQL_NATIVE_PASSWORD));
        Deencapsulation.setField(Env.getCurrentEnv(), "authenticationIntegrationRuntime",
                new AuthenticationIntegrationRuntime(plugins));
        // aws_iam and oidc are the two types that need TLS
        for (String type : List.of("ldap", "aws_iam", "oidc", "native")) {
            Env.getCurrentEnv().getAuthenticationIntegrationMgr().createAuthenticationIntegration("corp_" + type, false,
                    Map.of("type", type, "enable_jit_user", "true"), "", Auth.ROOT_USER);
        }

        createDatabase(DB_NAME);
        for (String user : List.of("golden identified by 'right'", "other identified by 'right'", "open",
                "in_ldap", "locked identified by 'right' account_lock", "in_ldap_locked account_lock",
                "impatient identified by 'right' failed_login_attempts 2 password_lock_time unbounded",
                "bound_native identified with authentication integration corp_native as 'external'",
                "bound_iam identified with authentication integration corp_aws_iam as 'external'",
                "bound_to_another identified with authentication integration corp_native as 'somebody'")) {
            executeNereidsSql("create user " + user);
        }
        for (String user : List.of("golden", "other")) {
            executeNereidsSql("grant select_priv on internal." + DB_NAME + ".* to " + user);
        }

        Mockito.when(ldap.doesUserExist(Mockito.startsWith("in_ldap"))).thenReturn(true);
        Mockito.when(ldap.checkUserPasswd(Mockito.startsWith("in_ldap"), Mockito.eq(RIGHT))).thenReturn(true);
        Mockito.when(ldap.checkUserPasswd(Mockito.eq("in_ldap"), Mockito.eq(UNREACHABLE)))
                .thenThrow(new RuntimeException("no route to the LDAP server"));
    }

    @Override
    protected void runAfterAll() {
        useDefaults();
        Deencapsulation.setField(AuthenticatorManager.class, "authTypeAuthenticator", originalAuthenticator);
        Deencapsulation.setField(Env.getCurrentEnv(), "authenticationIntegrationRuntime", originalRuntime);
    }

    @Test
    public void testLogins() throws Exception {
        for (Runnable scenarios : List.<Runnable>of(this::nativePassword, this::cachingSha2Password,
                this::clearPassword, this::token, this::authenticationChain, this::boundAccounts,
                this::clientCertificates, this::proxies, this::lockedAccounts, this::firstLogin, this::changeUser)) {
            useDefaults();
            scenarios.run();
        }
        ProtocolGolden.verify(GOLDEN_FILE, transcript.toString());
    }

    private void useDefaults() {
        Config.authentication_chain = "";
        Config.enable_proxy_protocol = false;
        Config.proxy_auth_enable = false;
        Config.mysql_caching_sha2_password_clients = "auto";
        useAuthenticator("default", new DefaultAuthenticator());
        Deencapsulation.setField(Env.getCurrentEnv().getAuth(), "ldapManager", originalLdap);
        setSecureInitialization(false);
        TestCertificateRuntimeAuthService.use(null);
    }

    private void nativePassword() {
        login("native password", as("golden", NATIVE, scramble(RIGHT)));
        login("native password, wrong", as("golden", NATIVE, scramble(WRONG)));
        login("native password, not given", as("golden", NATIVE, nothing()));
        login("native password, cut short", as("golden", NATIVE, bytes("8 bytes", new byte[8])));
        login("native password, unknown account", as("nobody", NATIVE, scramble(RIGHT)));
        login("account without a password", as("open", NATIVE, nothing()));
        login("account without a password, one given", as("open", NATIVE, scramble(RIGHT)));
        login("user name with a workload group", as("golden#high", NATIVE, scramble(RIGHT)));
        login("no user name", as("", NATIVE, scramble(RIGHT)));
        login("no user name, no password", as("", NATIVE, nothing()));
        login("database", as("golden", NATIVE, scramble(RIGHT)).database(DB_NAME));
        login("database, unknown", as("golden", NATIVE, scramble(RIGHT)).database("no_such_db"));
        login("database, no privilege", as("open", NATIVE, nothing()).database(DB_NAME));
        login("client without authentication plugins",
                as("golden", null, scramble(RIGHT)).without(Flag.CLIENT_PLUGIN_AUTH));
        login("client that is older than protocol 4.1",
                as("golden", null, scramble(RIGHT)).without(Flag.CLIENT_PROTOCOL_41));
        login("client that asks for TLS, which is off", as("golden", NATIVE, scramble(RIGHT)).with(Flag.CLIENT_SSL));
        login("client that leaves after the greeting", leaves());

        // A client with another plugin is told to use mysql_native_password.
        login("switch to the native password", as("golden", SHA2, sha2Scramble()), scramble(RIGHT));
        login("switch to the native password, wrong", as("golden", SHA2, sha2Scramble()), scramble(WRONG));
        login("switch to the native password, account without one", as("open", SHA2, nothing()), nothing());
        login("switch to the native password, client leaves", as("golden", SHA2, sha2Scramble()), leaves());
        login("switch to the native password from an unknown plugin",
                as("golden", "client_ed25519", bytes("64 bytes", new byte[64])), scramble(RIGHT));
    }

    private void cachingSha2Password() {
        login("caching_sha2_password", mysql9("golden"), sha2Scramble(), requestsKey(), encrypted(RIGHT, OAEP));
        login("caching_sha2_password, the padding of Connector/J", mysql9("golden"),
                sha2Scramble(), requestsKey(), encrypted(RIGHT, PKCS1));
        login("caching_sha2_password, client that has the key", mysql9("golden"),
                sha2Scramble(), encrypted(RIGHT, OAEP));
        login("caching_sha2_password, wrong", mysql9("golden"), sha2Scramble(), requestsKey(), encrypted(WRONG, OAEP));
        login("caching_sha2_password, account without a password", mysql9("open"), zeroByte());
        login("caching_sha2_password, none given", mysql9("golden"), nothing());
        login("caching_sha2_password, scramble of a wrong length", mysql9("golden"), bytes("20 bytes", new byte[20]));
        login("caching_sha2_password, not encrypted with the key", mysql9("golden"),
                sha2Scramble(), requestsKey(), bytes("256 bytes", new byte[256]));
        login("caching_sha2_password, client leaves at the scramble", mysql9("golden"), leaves());
        login("caching_sha2_password, client leaves at the password", mysql9("golden"), sha2Scramble(), leaves());
        login("caching_sha2_password, client leaves with the key", mysql9("golden"),
                sha2Scramble(), requestsKey(), leaves());
        login("caching_sha2_password over TLS", channel().overTls(), mysql9("golden"), sha2Scramble(), clear(RIGHT));
        login("caching_sha2_password over TLS, wrong", channel().overTls(),
                mysql9("golden"), sha2Scramble(), clear(WRONG));

        login("caching_sha2_password, client of MySQL 8", as("golden", SHA2, sha2Scramble()).version("8.4.3"),
                scramble(RIGHT));
        Config.mysql_caching_sha2_password_clients = "all";
        login("caching_sha2_password for all, client of MySQL 8", as("golden", SHA2, sha2Scramble()).version("8.4.3"),
                sha2Scramble(), requestsKey(), encrypted(RIGHT, OAEP));
        Config.mysql_caching_sha2_password_clients = "none";
        login("caching_sha2_password for nobody, client of MySQL 9", mysql9("golden"), scramble(RIGHT));
    }

    private void clearPassword() {
        useLdap();
        login("LDAP", as("in_ldap", NATIVE, scramble(RIGHT)), clear(RIGHT));
        login("LDAP, no account in Doris", as("in_ldap_only", NATIVE, scramble(RIGHT)), clear(RIGHT));
        login("LDAP, wrong password", as("in_ldap", NATIVE, scramble(RIGHT)), clear(WRONG));
        login("LDAP, no password", as("in_ldap", NATIVE, nothing()), clear(""));
        login("LDAP, server not reachable", as("in_ldap", NATIVE, nothing()), clear(UNREACHABLE));
        login("LDAP, client leaves", as("in_ldap", NATIVE, scramble(RIGHT)), leaves());
        login("LDAP, account locked in Doris", as("in_ldap_locked", NATIVE, scramble(RIGHT)), clear(RIGHT));
        login("LDAP, caching_sha2_password does not matter", mysql9("in_ldap"), clear(RIGHT));
        login("LDAP, account that is not in there", as("golden", NATIVE, scramble(RIGHT)));
    }

    private void token() {
        usePlugin("oidc");
        login("token over TLS", channel().overTls(), as("alice", OIDC, text(TOKEN)));
        login("token over TLS, as MySQL packs it", channel().overTls(), as("alice", OIDC, packed(TOKEN)));
        login("token over TLS, account in Doris", channel().overTls(), as("golden", OIDC, text(TOKEN)));
        login("token over TLS, refused", channel().overTls(), as("alice", OIDC, text("eyJ-old")));
        login("token over TLS, sent when asked", channel().overTls(), as("alice", OIDC, nothing()), clear(TOKEN));
        login("token over TLS, client leaves when asked", channel().overTls(), as("alice", OIDC, nothing()), leaves());
        login("token without TLS", as("alice", OIDC, text(TOKEN)));
        // This plugin takes tokens, too, but does not say that it needs TLS. The token still does.
        usePlugin("token");
        login("token without TLS for another plugin", as("alice", OIDC, text(TOKEN)));
        usePlugin("ldap");
        login("plugin that cannot reach its server", as("alice", NATIVE, nothing()), clear(UNREACHABLE));
        // This one wants a native password.
        usePlugin("native");
        login("plugin for a native password", as("alice", NATIVE, scramble(RIGHT)));
        login("plugin for a native password, wrong", as("alice", NATIVE, scramble(WRONG)));
        login("plugin for a native password, client switches", as("alice", SHA2, sha2Scramble()), scramble(RIGHT));
    }

    private void authenticationChain() {
        Config.authentication_chain = "corp_ldap";
        login("chain, not needed", as("golden", NATIVE, scramble(RIGHT)));
        login("chain asks for the password again", as("alice", NATIVE, scramble(RIGHT)), clear(RIGHT));
        login("chain, for an account in Doris", as("golden", NATIVE, scramble(WRONG)), clear(RIGHT));
        login("chain, wrong password", as("alice", NATIVE, scramble(RIGHT)), clear(WRONG));
        login("chain, client leaves", as("alice", NATIVE, scramble(RIGHT)), leaves());
        login("chain, not for root", as("root", NATIVE, scramble(WRONG)));
        useLdap();
        login("chain after LDAP does not ask again", as("in_ldap", NATIVE, scramble(RIGHT)), clear(WRONG));

        useAuthenticator("default", new DefaultAuthenticator());
        Config.authentication_chain = "corp_oidc";
        login("chain that needs TLS does not ask without it", as("alice", NATIVE, scramble(RIGHT)));
        login("chain with the token of the login", channel().overTls(),
                as("alice", OIDC, text(TOKEN)), scramble(RIGHT));
        login("chain with the token of the login, no TLS", as("alice", OIDC, text(TOKEN)), scramble(RIGHT));
        login("chain over TLS asks for the token", channel().overTls(), as("alice", NATIVE, scramble(RIGHT)),
                clear(TOKEN));
        usePlugin("ldap");
        login("chain with the token that was sent when asked", channel().overTls(), as("alice", OIDC, nothing()),
                clear(TOKEN));
        login("chain with the token that was sent when asked, no TLS", as("alice", OIDC, nothing()), clear(TOKEN));

        useAuthenticator("default", new DefaultAuthenticator());
        Config.authentication_chain = "no_such_integration";
        login("chain that does not exist", as("alice", NATIVE, scramble(RIGHT)));
    }

    private void boundAccounts() {
        login("bound account", as("bound_native", NATIVE, scramble(RIGHT)));
        login("bound account, wrong password", as("bound_native", NATIVE, scramble(WRONG)));
        login("bound account, client switches", as("bound_native", SHA2, sha2Scramble()), scramble(RIGHT));
        login("bound account, of somebody else", as("bound_to_another", NATIVE, scramble(RIGHT)));
        login("bound account that needs TLS", as("bound_iam", NATIVE, scramble(RIGHT)));
        login("bound account over TLS", channel().overTls(), as("bound_iam", NATIVE, scramble(RIGHT)), clear(RIGHT));
        Config.authentication_chain = "corp_ldap";
        login("bound account does not use the chain", as("bound_native", NATIVE, scramble(WRONG)));
    }

    private void clientCertificates() {
        UserIdentity golden = UserIdentity.createAnalyzedUserIdentWithIp("golden", "%");
        certificateCheck(CertificateAuthDecision.reject("SAN does not match"));
        login("client certificate, refused", channel().overTls(), as("golden", NATIVE, scramble(RIGHT)));
        certificateCheck(CertificateAuthDecision.reject(null));
        login("client certificate, refused without a reason", as("golden", NATIVE, scramble(RIGHT)));
        certificateCheck(CertificateAuthDecision.verified(golden, true));
        login("client certificate instead of a password", channel().overTls(), as("golden", SHA2, nothing()));
        login("client certificate instead of a password, bound account", channel().overTls(),
                as("bound_native", NATIVE, scramble(RIGHT)));
        certificateCheck(CertificateAuthDecision.verified(
                UserIdentity.createAnalyzedUserIdentWithIp("locked", "%"), true));
        login("client certificate instead of a password, locked account", channel().overTls(),
                as("locked", NATIVE, scramble(RIGHT)));
        certificateCheck(CertificateAuthDecision.verified(golden, false));
        login("client certificate and password", channel().overTls(), as("golden", NATIVE, scramble(RIGHT)));
        login("client certificate and password, wrong", channel().overTls(), as("golden", NATIVE, scramble(WRONG)));
        // The certificate decides which account it is, not the name in the login.
        login("client certificate of another account", channel().overTls(), as("nobody", NATIVE, scramble(RIGHT)));
    }

    private void proxies() {
        // A proxy that logs in for its own client: the client's scramble belongs to the nonce of the proxy.
        Config.proxy_auth_enable = true;
        login("nonce of a proxy", as("golden", NATIVE, proxyScramble(RIGHT)).nonce(PROXY_NONCE));
        login("nonce of a proxy, wrong password", as("golden", NATIVE, proxyScramble(WRONG)).nonce(PROXY_NONCE));
        login("nonce of a proxy, but the scramble is not", as("golden", NATIVE, scramble(RIGHT)).nonce(PROXY_NONCE));
        login("nonce of a proxy, caching_sha2_password", mysql9("golden").nonce(PROXY_NONCE),
                sha2Scramble(), requestsKey(), encrypted(RIGHT, OAEP));
        usePlugin("native");
        login("nonce of a proxy, plugin", as("alice", NATIVE, proxyScramble(RIGHT)).nonce(PROXY_NONCE));
        useAuthenticator("default", new DefaultAuthenticator());
        Config.proxy_auth_enable = false;
        login("nonce of a proxy, ignored", as("golden", NATIVE, scramble(RIGHT)).nonce(PROXY_NONCE));

        // A proxy that forwards the connection, and says first where it comes from.
        Config.enable_proxy_protocol = true;
        login("PROXY protocol", channel().behind(FORWARDED), as("golden", NATIVE, scramble(RIGHT)));
        login("PROXY protocol, wrong password", channel().behind(FORWARDED), as("golden", NATIVE, scramble(WRONG)));
        usePlugin("native");
        login("PROXY protocol, plugin", channel().behind(FORWARDED), as("alice", NATIVE, scramble(RIGHT)));
    }

    private void lockedAccounts() {
        login("locked account", as("locked", NATIVE, scramble(RIGHT)));
        login("locked account, wrong password", as("locked", NATIVE, scramble(WRONG)));
        login("two failures lock the account: first", as("impatient", NATIVE, scramble(WRONG)));
        login("two failures lock the account: second", as("impatient", NATIVE, scramble(WRONG)));
        login("two failures lock the account: third", as("impatient", NATIVE, scramble(RIGHT)));
    }

    // A new cluster: root has no password yet, may only log in from the machine itself, and has to set one.
    private void firstLogin() {
        setSecureInitialization(true);
        login("first login", channel("127.0.0.1"), as("root", NATIVE, nothing()));
        login("first login, caching_sha2_password", channel("127.0.0.1"), mysql9("root"), zeroByte());
        login("first login with a database", channel("127.0.0.1"),
                as("root", NATIVE, nothing()).database("information_schema"));
        login("first login from another machine", as("root", NATIVE, nothing()));
        login("first login with a password", channel("127.0.0.1"), as("root", NATIVE, scramble(RIGHT)));
        login("first login as admin", channel("127.0.0.1"), as("admin", NATIVE, nothing()));
        Config.enable_proxy_protocol = true;
        login("first login through a proxy", channel("127.0.0.1").behind("PROXY UNKNOWN\r\n"),
                as("root", NATIVE, nothing()));
        Config.enable_proxy_protocol = false;
        certificateCheck(CertificateAuthDecision.verified(UserIdentity.ROOT, true));
        login("first login with a client certificate", channel("127.0.0.1").overTls(), as("root", NATIVE, nothing()));
        login("first login with a client certificate from another machine", channel().overTls(),
                as("root", NATIVE, nothing()));
        Config.enable_proxy_protocol = true;
        login("first login with a client certificate through a proxy",
                channel("127.0.0.1").overTls().behind("PROXY UNKNOWN\r\n"), as("root", NATIVE, nothing()));
    }

    private void changeUser() {
        changeUser("change user", channel(), to("other", NATIVE, scramble(RIGHT)));
        changeUser("change user, wrong password", channel(), to("other", NATIVE, scramble(WRONG)));
        changeUser("change user, unknown account", channel(), to("nobody", NATIVE, scramble(RIGHT)));
        changeUser("change user, account without a password", channel(), to("open", NATIVE, nothing()));
        changeUser("change user, locked account", channel(), to("locked", NATIVE, scramble(RIGHT)));
        changeUser("change user, bound account", channel(), to("bound_native", NATIVE, scramble(RIGHT)));
        changeUser("change user, root", channel(), to("root", NATIVE, nothing()));
        changeUser("change user, admin with another plugin", channel(), to("admin", SHA2, sha2Scramble()),
                scramble(RIGHT));
        changeUser("change user, database", channel(), to("other", NATIVE, scramble(RIGHT)).database(DB_NAME));
        changeUser("change user, unknown database", channel(),
                to("other", NATIVE, scramble(RIGHT)).database("no_such_db"));
        changeUser("change user, database without a privilege", channel(),
                to("open", NATIVE, nothing()).database(DB_NAME));
        changeUser("change user, switch to the native password", channel(), to("other", SHA2, sha2Scramble()),
                scramble(RIGHT));
        changeUser("change user, switch to the native password, wrong", channel(), to("other", SHA2, sha2Scramble()),
                scramble(WRONG));
        changeUser("change user, switch to the native password, client leaves", channel(),
                to("other", SHA2, sha2Scramble()), leaves());

        // The client said at the login that it is of MySQL 9.
        Answer sha2 = to("other", SHA2, nothing());
        changeUserOfMysql9("change user, caching_sha2_password", channel(), sha2,
                sha2Scramble(), requestsKey(), encrypted(RIGHT, OAEP));
        changeUserOfMysql9("change user, caching_sha2_password, wrong", channel(), sha2,
                sha2Scramble(), requestsKey(), encrypted(WRONG, OAEP));
        changeUserOfMysql9("change user, caching_sha2_password, account without a password", channel(),
                to("open", SHA2, nothing()), zeroByte());
        changeUserOfMysql9("change user, caching_sha2_password, scramble of a wrong length", channel(), sha2,
                bytes("20 bytes", new byte[20]));
        changeUserOfMysql9("change user, caching_sha2_password, client leaves", channel(), sha2,
                sha2Scramble(), leaves());
        changeUserOfMysql9("change user, caching_sha2_password over TLS", channel().overTls(), sha2,
                sha2Scramble(), clear(RIGHT));

        useLdap();
        changeUser("change user does not ask LDAP", channel(), to("in_ldap", NATIVE, scramble(RIGHT)));
        useAuthenticator("default", new DefaultAuthenticator());
        setSecureInitialization(true);
        changeUserAfter(as("root", NATIVE, nothing()), "change user before the first password is set",
                channel("127.0.0.1"), to("golden", NATIVE, scramble(RIGHT)));
        setSecureInitialization(false);
        Config.enable_proxy_protocol = true;
        changeUser("change user, PROXY protocol", channel().behind(FORWARDED), to("other", NATIVE, scramble(RIGHT)));
    }

    private void login(String title, Answer... answers) {
        login(title, channel(), answers);
    }

    private void login(String title, LoginChannel channel, Answer... answers) {
        say("=== " + title);
        channel.logIn(answers);
        say("");
    }

    private void changeUser(String title, LoginChannel channel, Answer... answers) {
        changeUserAfter(as("golden", NATIVE, scramble(RIGHT)), title, channel, answers);
    }

    private void changeUserOfMysql9(String title, LoginChannel channel, Answer... answers) {
        changeUserAfter(as("golden", NATIVE, scramble(RIGHT)).version("9.1.0"), title, channel, answers);
    }

    private void changeUserAfter(AccountPacket login, String title, LoginChannel channel, Answer... answers) {
        say("=== " + title);
        int start = transcript.length();
        channel.logIn(login);
        transcript.setLength(start); // the cases above have the logins
        channel.request(answers);
        say("");
    }

    private void say(String line) {
        transcript.append(line).append('\n');
    }

    private LoginChannel channel() {
        return channel(CLIENT_IP);
    }

    private LoginChannel channel(String peer) {
        return new LoginChannel(peer);
    }

    private static void useAuthenticator(String type, Authenticator authenticator) {
        Config.authentication_type = type;
        Deencapsulation.setField(AuthenticatorManager.class, "authTypeAuthenticator", authenticator);
    }

    private void useLdap() {
        useAuthenticator("ldap", new LdapAuthenticator());
        Deencapsulation.setField(Env.getCurrentEnv().getAuth(), "ldapManager", ldap);
    }

    private void usePlugin(String type) {
        useAuthenticator(type, Deencapsulation.newInstance(AuthenticationPluginAuthenticator.class, type,
                Map.of("enable_jit_user", "true"), plugins));
    }

    private static void setSecureInitialization(boolean on) {
        Deencapsulation.setField(Env.getCurrentEnv().getAuth().getUserManager(), "secureInitialization", on);
    }

    private void certificateCheck(CertificateAuthDecision decision) {
        TestCertificateRuntimeAuthService.use(new CertificateRuntimeAuthService() {
            @Override
            public CertificateAuthDecision authenticateLive(String user, String remoteIp, X509Certificate certificate) {
                say("certificate check: " + user + " from " + remoteIp + ", "
                        + (certificate == null ? "no certificate" : certificate));
                return decision;
            }

            @Override
            public CertificateAuthDecision authenticateForwarded(String user, String remoteIp,
                    ForwardedCertificateInfo certificate) {
                throw new UnsupportedOperationException();
            }
        });
    }

    /** The server side of one connection. It asks the script for what the client sends. */
    private final class LoginChannel extends RecordingMysqlChannel {
        private final ConnectContext ctx = new ConnectContext(new MysqlProtocolAdapter(this));
        private final Deque<Answer> script = new ArrayDeque<>();
        private final String peer;
        private ByteBuffer header = ByteBuffer.allocate(0);
        private X509Certificate certificate;
        private byte[] nonce;
        private int shown;
        private MysqlConnectProcessor processor;

        private LoginChannel(String peer) {
            this.peer = peer;
            this.remoteIp = peer;
            ctx.setConnectionId(CONNECTION_ID);
            ctx.setEnv(Env.getCurrentEnv());
        }

        private LoginChannel overTls() {
            setSslMode(true);
            certificate = Mockito.mock(X509Certificate.class, "the certificate of the client");
            return this;
        }

        private LoginChannel behind(String proxyHeader) {
            header = ByteBuffer.wrap(proxyHeader.getBytes(StandardCharsets.US_ASCII));
            return this;
        }

        private void logIn(Answer... answers) {
            current = this;
            script.addAll(List.of(answers));
            StreamConnection connection = Mockito.mock(StreamConnection.class);
            Mockito.when(connection.getPeerAddress()).thenReturn(new InetSocketAddress(peer, 50000));
            try {
                new AcceptListener(new ConnectScheduler(10)).handleConnection(ctx, connection);
            } finally {
                connectContext.setThreadLocalInfo();
            }
            finish(processor != null);
        }

        // What ReadListener does when the client sends something.
        private void request(Answer... answers) {
            script.addAll(List.of(answers));
            shown = getOutbound().size();
            boolean open = true;
            ctx.setThreadLocalInfo();
            try {
                processor.processOnce();
            } catch (Throwable e) {
                open = false;
            } finally {
                connectContext.setThreadLocalInfo();
            }
            finish(open && !ctx.isKilled());
        }

        private void finish(boolean open) {
            showResponse();
            script.forEach(answer -> say("not asked for: " + answer.text()));
            if (!open) {
                say("the server closes the connection");
                return;
            }
            StringBuilder session = new StringBuilder("session: ").append(ctx.getCurrentUserIdentity())
                    .append(" from ").append(ctx.getRemoteIP());
            if (ctx.getIsTempUser()) {
                session.append(", an account that is not in Doris");
            }
            if (ctx.isPasswordResetRequired()) {
                session.append(", has to set its password");
            }
            if (!Strings.isNullOrEmpty(ctx.getDatabase())) {
                session.append(", in ").append(ctx.getDefaultCatalog()).append('.').append(ctx.getDatabase());
            }
            if (ctx.getAuthenticatedPrincipal() != null) {
                session.append(", ").append(ctx.getAuthenticatedPrincipal().getName()).append(" for ")
                        .append(ctx.getAuthenticatedPrincipal().getAuthenticator());
            }
            ctx.getSessionContext().getDelegatedCredential().ifPresent(credential ->
                    session.append(", keeps ").append(credential.getType()).append(' ').append(credential.getToken()));
            say(session.toString());
        }

        private void showResponse() {
            for (; shown < getOutbound().size(); shown++) {
                RecordedPacket packet = getOutbound().get(shown);
                say("server " + packet.getSequenceId() + ": " + describe(packet.getPayload())
                        + (packet.isFlushed() ? "" : ", not flushed"));
            }
        }

        private String describe(byte[] packet) {
            if (nonce == null) {
                return describeGreeting(packet);
            }
            for (String plugin : List.of(NATIVE, SHA2)) {
                if (Arrays.equals(packet, Bytes.concat(new byte[] {(byte) 0xfe}, terminated(plugin), nonce,
                        new byte[1]))) {
                    return "use " + plugin + ", with the nonce of the greeting";
                }
            }
            if (Arrays.equals(packet, Bytes.concat(new byte[] {(byte) 0xfe}, terminated(CLEAR), new byte[1]))) {
                return "use " + CLEAR;
            }
            if (Arrays.equals(packet, new byte[] {1, 4})) {
                return "send the password itself";
            }
            if (packet.length > 100 && packet[0] == 1) {
                return describeKey(packet);
            }
            if (packet.length > 9 && packet[0] == (byte) 0xff && packet[3] == '#') {
                return "ERR " + ((packet[1] & 0xff) | (packet[2] & 0xff) << 8) + " "
                        + new String(packet, 4, 5, StandardCharsets.US_ASCII) + " "
                        + new String(packet, 9, packet.length - 9, StandardCharsets.UTF_8);
            }
            return (packet.length > 0 && packet[0] == 0 ? "OK " : "") + HexFormat.ofDelimiter(" ").formatHex(packet);
        }

        // Protocol version, server version, connection id, 8 bytes of the nonce, 19 bytes of fixed length, the rest of
        // the nonce, the name of the plugin.
        private String describeGreeting(byte[] packet) {
            int first = 1;
            while (packet[first++] != 0) {
                continue;
            }
            first += 4;
            int second = first + 8 + 19;
            nonce = Bytes.concat(Arrays.copyOfRange(packet, first, first + 8),
                    Arrays.copyOfRange(packet, second, second + 12));
            byte[] masked = packet.clone();
            Arrays.fill(masked, first, first + 8, (byte) '?');
            Arrays.fill(masked, second, second + 12, (byte) '?');
            if (Arrays.equals(masked, firstGreeting)) {
                return "greeting";
            }
            firstGreeting = firstGreeting == null ? masked : firstGreeting;
            return "greeting, without the nonce\n" + MysqlPacketText.hexDump(masked).stripTrailing();
        }

        private String describeKey(byte[] packet) {
            String pem = new String(packet, 1, packet.length - 1, StandardCharsets.US_ASCII);
            String key = pem.replaceAll("-----[A-Z ]*-----", "");
            try {
                serverKey = KeyFactory.getInstance("RSA").generatePublic(
                        new X509EncodedKeySpec(Base64.getMimeDecoder().decode(key)));
            } catch (Exception e) {
                return HexFormat.ofDelimiter(" ").formatHex(packet);
            }
            String again = "-----BEGIN PUBLIC KEY-----\n"
                    + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(serverKey.getEncoded())
                    + "\n-----END PUBLIC KEY-----\n";
            return again.equals(pem) ? "RSA public key, " + packet.length + " bytes"
                    : HexFormat.ofDelimiter(" ").formatHex(packet);
        }

        @Override
        public ByteBuffer fetchOnePacket() {
            showResponse();
            Answer answer = script.poll();
            if (answer == null) {
                say("client: does not know what else the server wants");
                return null;
            }
            say("client: " + answer.text());
            byte[] packet;
            try {
                packet = answer.packet(this);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            if (packet == null) {
                return null;
            }
            queueRequest(packet);
            return super.fetchOnePacket();
        }

        @Override
        public int testReadWithTimeout(ByteBuffer buffer, long timeoutMs) {
            return read(buffer);
        }

        @Override
        public int read(ByteBuffer buffer) {
            int length = Math.min(buffer.remaining(), header.remaining());
            for (int i = 0; i < length; i++) {
                buffer.put(header.get());
            }
            return length;
        }

        @Override
        public String getRemoteIp() {
            return remoteIp;
        }

        @Override
        public X509Certificate getClientCertificate() {
            return certificate;
        }

        @Override
        public void startAcceptQuery(ConnectContext connectContext, MysqlConnectProcessor connectProcessor) {
            processor = connectProcessor;
        }
    }

    /** What the client sends next. */
    private interface Answer {
        String text();

        /** The packet, given what the client received on this connection; null if it closes the connection. */
        byte[] packet(LoginChannel channel) throws Exception;
    }

    @FunctionalInterface
    private interface Content {
        byte[] of(LoginChannel channel) throws Exception;
    }

    private record Reply(String text, Content content) implements Answer {
        @Override
        public byte[] packet(LoginChannel channel) throws Exception {
            return content.of(channel);
        }
    }

    private static Answer leaves() {
        return new Reply("closes the connection", channel -> null);
    }

    private static Answer bytes(String text, byte[] bytes) {
        return new Reply(text, channel -> bytes);
    }

    private static Answer nothing() {
        return bytes("nothing", new byte[0]);
    }

    private static Answer zeroByte() {
        return bytes("a zero byte", new byte[1]);
    }

    private static Answer text(String text) {
        return bytes(text, text.getBytes(StandardCharsets.UTF_8));
    }

    // What the client plugin of MySQL sends: flags, and the token with its length in front.
    private static Answer packed(String token) {
        return bytes("flags and " + token, Bytes.concat(new byte[] {1, (byte) token.length()},
                token.getBytes(StandardCharsets.UTF_8)));
    }

    private static Answer clear(String password) {
        return bytes('"' + password + '"', terminated(password));
    }

    private static Answer scramble(String password) {
        return new Reply("scramble of \"" + password + '"', channel -> scramble(password, channel.nonce));
    }

    private static Answer proxyScramble(String password) {
        return bytes("scramble of \"" + password + "\" with the nonce of the proxy", scramble(password, PROXY_NONCE));
    }

    // Doris cannot check it, so it does not matter what it is.
    private static Answer sha2Scramble() {
        return bytes("32 bytes", new byte[32]);
    }

    private static Answer requestsKey() {
        return bytes("asks for the public key", new byte[] {2});
    }

    // The key is the one that the server sent last, maybe on an earlier connection.
    private Answer encrypted(String password, String padding) {
        return new Reply('"' + password + "\" encrypted, " + padding, channel -> {
            byte[] plain = terminated(password);
            for (int i = 0; i < plain.length; i++) {
                plain[i] ^= channel.nonce[i % channel.nonce.length];
            }
            Cipher cipher = Cipher.getInstance(padding);
            cipher.init(Cipher.ENCRYPT_MODE, serverKey);
            return cipher.doFinal(plain);
        });
    }

    // SHA1(password) XOR SHA1(nonce + SHA1(SHA1(password)))
    private static byte[] scramble(String password, byte[] nonce) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            byte[] first = sha1.digest(password.getBytes(StandardCharsets.UTF_8));
            byte[] second = sha1.digest(Bytes.concat(nonce, sha1.digest(first)));
            for (int i = 0; i < first.length; i++) {
                first[i] ^= second[i];
            }
            return first;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] terminated(String text) {
        return (text + '\0').getBytes(StandardCharsets.UTF_8);
    }

    private static AccountPacket as(String user, String plugin, Answer response) {
        return new AccountPacket(false, user, plugin, response);
    }

    // MySQL 9 has no mysql_native_password. Such a client keeps its own plugin, and sends the password itself.
    private static AccountPacket mysql9(String user) {
        return as(user, SHA2, nothing()).version("9.1.0");
    }

    private static AccountPacket to(String user, String plugin, Answer response) {
        return new AccountPacket(true, user, plugin, response);
    }

    /** The first packet of a client, or its COM_CHANGE_USER. */
    private static class AccountPacket implements Answer {
        private final boolean change;
        private final String user;
        private final String plugin;
        private final Answer response;
        private int flags = CLIENT_FLAGS;
        private String database = "";
        private String version;
        private byte[] proxyNonce;
        private String text;

        private AccountPacket(boolean change, String user, String plugin, Answer response) {
            this.change = change;
            this.user = user;
            this.plugin = plugin;
            this.response = response;
            this.text = (change ? "changes to \"" : "logs in as \"") + user + "\", "
                    + (plugin == null ? "no plugin" : plugin) + ", " + response.text();
        }

        private AccountPacket with(Flag flag) {
            text += ", " + flag;
            flags |= flag.getFlagBit();
            return this;
        }

        private AccountPacket without(Flag flag) {
            text += ", no " + flag;
            flags &= ~flag.getFlagBit();
            return this;
        }

        private AccountPacket database(String name) {
            text += ", database " + name;
            flags |= Flag.CLIENT_CONNECT_WITH_DB.getFlagBit();
            database = name;
            return this;
        }

        private AccountPacket version(String clientVersion) {
            text += ", version " + clientVersion;
            flags |= Flag.CLIENT_CONNECT_ATTRS.getFlagBit();
            version = clientVersion;
            return this;
        }

        private AccountPacket nonce(byte[] nonce) {
            text += ", nonce of a proxy";
            proxyNonce = nonce;
            return this;
        }

        @Override
        public String text() {
            return text;
        }

        @Override
        public byte[] packet(LoginChannel channel) throws Exception {
            byte[] auth = response.packet(channel);
            ByteBuffer packet = ByteBuffer.allocate(1024).order(ByteOrder.LITTLE_ENDIAN);
            if (change) {
                packet.put((byte) 0x11).put(terminated(user)).put((byte) auth.length).put(auth)
                        .put(terminated(database)).putShort((short) 33).put(terminated(plugin));
                return Arrays.copyOf(packet.array(), packet.position());
            }
            packet.putInt(flags).putInt(1 << 24).put((byte) 33);
            packet.put(proxyNonce == null ? new byte[23]
                    : Bytes.concat(Config.proxy_auth_magic_prefix.getBytes(StandardCharsets.US_ASCII), proxyNonce));
            packet.put(terminated(user)).put((byte) auth.length).put(auth);
            if (!database.isEmpty()) {
                packet.put(terminated(database));
            }
            if (plugin != null) {
                packet.put(terminated(plugin));
            }
            if (version != null) {
                byte[] name = "_client_version".getBytes(StandardCharsets.US_ASCII);
                byte[] value = version.getBytes(StandardCharsets.US_ASCII);
                packet.put((byte) (name.length + value.length + 2));
                packet.put((byte) name.length).put(name).put((byte) value.length).put(value);
            }
            return Arrays.copyOf(packet.array(), packet.position());
        }
    }

    private AuthenticationPluginFactory plugin(String type, String credentialType) {
        return new AuthenticationPluginFactory() {
            @Override
            public String name() {
                return type;
            }

            @Override
            public AuthenticationPlugin create() {
                return new FakePlugin(type, credentialType);
            }
        };
    }

    /** Takes one type of credential, and writes down what it is asked. */
    private final class FakePlugin implements AuthenticationPlugin {
        private final String type;
        private final String credentialType;

        private FakePlugin(String type, String credentialType) {
            this.type = type;
            this.credentialType = credentialType;
        }

        @Override
        public String name() {
            return type;
        }

        @Override
        public boolean requiresClearPassword() {
            return !CredentialType.MYSQL_NATIVE_PASSWORD.equals(credentialType);
        }

        @Override
        public boolean supports(AuthenticationRequest request) {
            boolean supported = credentialType.equals(request.getCredentialType());
            say("plugin " + type + (supported ? " checks " : " cannot check ") + request.getUsername() + " from "
                    + request.getRemoteHost() + ", " + request.getClientType() + ", " + request.getCredentialType()
                    + " " + describe(request));
            return supported;
        }

        @Override
        public AuthenticationResult authenticate(AuthenticationRequest request, AuthenticationIntegration integration) {
            String expected = CredentialType.OAUTH_TOKEN.equals(credentialType) ? '"' + TOKEN + '"' : '"' + RIGHT + '"';
            if (describe(request).startsWith('"' + UNREACHABLE + '"')) {
                return AuthenticationResult.failure(new AuthenticationException("no route to the server",
                        AuthenticationFailureType.SOURCE_UNAVAILABLE));
            }
            if (!describe(request).contains(expected)) {
                // Clients see what is wrong with a token, but not what is wrong with a password.
                return AuthenticationResult.failure(new AuthenticationException("OIDC token has expired",
                        AuthenticationFailureType.BAD_CREDENTIAL));
            }
            return AuthenticationResult.success(BasicPrincipal.builder().name(request.getUsername())
                    .authenticator(integration.getName()).externalPrincipal("external").build());
        }

        private String describe(AuthenticationRequest request) {
            byte[] credential = request.getCredential();
            Map<String, Object> properties = new TreeMap<>(request.getProperties());
            byte[] nonce = (byte[]) properties.get("mysql.random_string");
            if (nonce == null) {
                return '"' + new String(credential, StandardCharsets.UTF_8) + "\" " + properties;
            }
            properties.put("mysql.random_string", Arrays.equals(nonce, current.nonce) ? "nonce of the greeting"
                    : Arrays.equals(nonce, PROXY_NONCE) ? "nonce of the proxy" : HexFormat.of().formatHex(nonce));
            return (Arrays.equals(credential, scramble(RIGHT, nonce)) ? "scramble of \"" + RIGHT + '"'
                    : Arrays.equals(credential, scramble(WRONG, nonce)) ? "scramble of \"" + WRONG + '"'
                    : HexFormat.of().formatHex(credential)) + " " + properties;
        }
    }
}
