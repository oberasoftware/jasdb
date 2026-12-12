package com.oberasoftware.jasdb.integration.rest;

import com.oberasoftware.jasdb.acl.BasicCredentials;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.security.SessionManager;
import com.oberasoftware.jasdb.engine.HomeLocatorUtil;
import com.oberasoftware.jasdb.rest.client.RestDBSession;
import com.oberasoftware.jasdb.rest.model.serializers.json.JsonRestResponseHandler;
import com.oberasoftware.jasdb.rest.model.streaming.OauthToken;
import com.oberasoftware.jasdb.service.JasDBMain;
import com.oberasoftware.jasdb.service.local.ApplicationContextProvider;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class SecureRestSessionTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final Map<String, String> previousProperties = new HashMap<>();

    private void setProperty(String name, String value) {
        previousProperties.put(name, System.setProperty(name, value));
    }

    @After
    public void stopDatabase() {
        try {
            if (JasDBMain.isStarted()) {
                JasDBMain.shutdown();
            }
        } finally {
            previousProperties.forEach((name, value) -> {
                if (value == null) {
                    System.clearProperty(name);
                } else {
                    System.setProperty(name, value);
                }
            });
        }
    }

    @Test
    public void missingBootstrapSecretRejectsFreshSecuredInstallation() throws Exception {
        setProperty(HomeLocatorUtil.JASDB_HOME, folder.newFolder().toString());
        setProperty("jasdb-config", "jasdb-secure-rest.xml");
        setProperty("jasdb.bootstrap-password-file", "");

        RuntimeException failure = assertThrows(RuntimeException.class, JasDBMain::start);
        Throwable cause = failure;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        assertTrue(cause.getMessage().contains("bootstrap password file"));
        assertFalse(JasDBMain.isStarted());
    }

    @Test
    public void newDatabaseAuthenticatesOverTlsAndRejectsFailedAndRevokedSessions() throws Exception {
        Path directory = folder.getRoot().toPath();
        String password = "+&% " + UUID.randomUUID();
        Path secret = Files.writeString(directory.resolve("bootstrap-password"), password);
        String storePassword = UUID.randomUUID().toString();
        Path store = directory.resolve("server.p12");
        ProcessBuilder keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                "-genkeypair", "-alias", "server", "-keyalg", "RSA", "-dname", "CN=localhost",
                "-ext", "SAN=DNS:localhost,IP:127.0.0.1", "-storetype", "PKCS12", "-keystore", store.toString(),
                "-storepass:env", "JASDB_TEST_STORE_PASSWORD", "-validity", "1", "-noprompt");
        keytool.environment().put("JASDB_TEST_STORE_PASSWORD", storePassword);
        assertEquals(0, keytool.inheritIO().start().waitFor());

        setProperty(HomeLocatorUtil.JASDB_HOME, directory.toString());
        setProperty("jasdb-config", "jasdb-secure-rest.xml");
        setProperty("jasdb.bootstrap-password-file", secret.toString());
        setProperty("server.address", "127.0.0.1");
        setProperty("server.ssl.key-store", store.toUri().toString());
        setProperty("server.ssl.key-store-password", storePassword);
        setProperty("server.ssl.enabled", "true");
        JasDBMain.start();
        var context = ApplicationContextProvider.getApplicationContext();
        int port = context.getEnvironment().getRequiredProperty("local.server.port", Integer.class);
        var sessions = context.getBean(SessionManager.class);
        assertTrue(sessions.getActiveSessions().isEmpty());

        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(KeyStore.getInstance(store.toFile(), storePassword.toCharArray()));
        var tls = SSLContext.getInstance("TLS");
        tls.init(null, trust.getTrustManagers(), null);
        URI base = URI.create("https://127.0.0.1:" + port);
        try (var http = HttpClient.newBuilder().sslContext(tls).connectTimeout(Duration.ofSeconds(5)).build()) {
            var instances = HttpRequest.newBuilder(base.resolve("/Instances")).timeout(Duration.ofSeconds(5));
            assertEquals(401, http.send(instances.GET().build(), HttpResponse.BodyHandlers.discarding()).statusCode());

            String form = "client_id=admin&client_secret=" + URLEncoder.encode(password, StandardCharsets.UTF_8);
            var login = HttpRequest.newBuilder(base.resolve("/token")).timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(form)).build();
            var response = http.send(login, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());
            OauthToken token = new JsonRestResponseHandler().deserialize(OauthToken.class, response.body());
            instances.header("sessionid", token.getSessionId());
            assertEquals(401, http.send(instances.build(), HttpResponse.BodyHandlers.discarding()).statusCode());
            instances.setHeader("oauth_token", UUID.randomUUID().toString());
            assertEquals(401, http.send(instances.build(), HttpResponse.BodyHandlers.discarding()).statusCode());
            instances.setHeader("oauth_token", token.getOauthToken());
            assertEquals(200, http.send(instances.build(), HttpResponse.BodyHandlers.discarding()).statusCode());
            sessions.endSession(token.getSessionId());
            assertEquals(401, http.send(instances.build(), HttpResponse.BodyHandlers.discarding()).statusCode());
        }

        var wrong = new BasicCredentials("admin", "localhost", password + "-invalid");
        assertThrows(JasDBStorageException.class, () -> new RestDBSession("default", "127.0.0.1", wrong, port, false));
        assertTrue(sessions.getActiveSessions().isEmpty());

        var credentials = new BasicCredentials("admin", "localhost", password);
        var defaultFactory = HttpsURLConnection.getDefaultSSLSocketFactory();
        var defaultVerifier = HttpsURLConnection.getDefaultHostnameVerifier();
        var client = new RestDBSession("default", "127.0.0.1", credentials, port, false);
        assertEquals("default", client.getInstances().getFirst().getInstanceId());
        assertSame(defaultFactory, HttpsURLConnection.getDefaultSSLSocketFactory());
        assertSame(defaultVerifier, HttpsURLConnection.getDefaultHostnameVerifier());
        assertThrows(JasDBStorageException.class, () -> new RestDBSession("default", "127.0.0.1", credentials, port));

        var active = sessions.getActiveSessions();
        assertEquals(1, active.size());
        sessions.endSession(active.getFirst().getSessionId());
        assertFalse(sessions.sessionValid(active.getFirst().getSessionId()));
        assertThrows(JasDBStorageException.class, client::getInstances);
    }
}
