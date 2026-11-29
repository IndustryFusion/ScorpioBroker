/*
 * Copyright (c) 2026 IndustryFusion Foundation
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package eu.neclab.ngsildbroker.allinone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.DataInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.smallrye.config.SmallRyeConfig;
import io.vertx.core.Vertx;
import io.vertx.core.net.PemTrustOptions;
import io.vertx.pgclient.PgConnectOptions;
import io.vertx.pgclient.PgConnection;

/**
 * POSTGRES_SSLMODE on the reactive pool, the one entities are read and written through (#18): the Vert.x
 * Postgres client, configured from the broker's properties, against a server that speaks Postgres up to the TLS
 * handshake. With verify-full it must refuse a certificate of another CA or for another host name; with require it
 * still connects to a server whose certificate it cannot check, as the platform's Postgres has. The certificates
 * are in src/test/resources/postgres-tls (generate.sh).
 */
public class PostgresTlsTest {

	private static final int SSL_REQUEST = 80877103;
	private static Vertx vertx;

	@BeforeAll
	static void start() {
		vertx = Vertx.vertx();
	}

	@AfterAll
	static void stop() throws Exception {
		vertx.close().toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS);
	}

	private static String resource(String name) throws URISyntaxException {
		return Paths.get(PostgresTlsTest.class.getResource("/postgres-tls/" + name).toURI()).toString();
	}

	/** The broker's configuration with the chart's variables, the mode and the CA it is given */
	private static SmallRyeConfig config(String mode) throws IOException, URISyntaxException {
		Map<String, String> env = PlatformConfigurationTest.chart();
		env.put("POSTGRES_SSLMODE", mode);
		env.put("POSTGRES_SSLROOTCERT", resource("ca.pem"));
		return PlatformConfigurationTest.config(env);
	}

	/**
	 * The options the reactive pg client of Quarkus builds from these properties: the SSL mode of the URL, trust-all,
	 * the host name verification unless it is NONE, and the PEM trust certificates when trust-certificate-pem is on
	 * or when certificates are given, as Quarkus' SSLConfigHelper.configurePemTrustOptions applies them
	 */
	private static PgConnectOptions options(SmallRyeConfig c, int port) {
		PgConnectOptions o = PgConnectOptions.fromUri(c.getValue("quarkus.datasource.reactive.url", String.class));
		o.setHost("localhost").setPort(port).setUser("ngb").setPassword("secret").setConnectTimeout(10000);
		o.setTrustAll(c.getValue("quarkus.datasource.reactive.trust-all", Boolean.class));
		String algorithm = c.getValue("quarkus.datasource.reactive.hostname-verification-algorithm", String.class);
		if (!"NONE".equalsIgnoreCase(algorithm)) {
			o.setHostnameVerificationAlgorithm(algorithm);
		}
		List<String> certs = c.getOptionalValues("quarkus.datasource.reactive.trust-certificate-pem.certs", String.class)
				.orElse(List.of());
		if (c.getValue("quarkus.datasource.reactive.trust-certificate-pem", Boolean.class) || !certs.isEmpty()) {
			PemTrustOptions pem = new PemTrustOptions();
			certs.forEach(pem::addCertPath);
			o.setPemTrustOptions(pem);
		}
		return o;
	}

	/**
	 * A server that answers the SSLRequest and does the TLS handshake with the certificate in the PKCS12 file; then it
	 * closes the connection. handshake is true when the client accepted the certificate.
	 */
	private static final class TlsServer implements AutoCloseable {
		final ServerSocket server;
		final CompletableFuture<Boolean> handshake = new CompletableFuture<>();

		TlsServer(String p12) throws Exception {
			KeyStore keys = KeyStore.getInstance("PKCS12");
			try (InputStream in = new FileInputStream(resource(p12))) {
				keys.load(in, "test".toCharArray());
			}
			KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
			kmf.init(keys, "test".toCharArray());
			SSLContext tls = SSLContext.getInstance("TLS");
			tls.init(kmf.getKeyManagers(), null, null);
			server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
			Thread thread = new Thread(() -> {
				try (Socket socket = server.accept()) {
					DataInputStream in = new DataInputStream(socket.getInputStream());
					int length = in.readInt();
					int code = in.readInt();
					if (length != 8 || code != SSL_REQUEST) {
						handshake.completeExceptionally(new IOException("no SSLRequest but " + length + "/" + code));
						return;
					}
					socket.getOutputStream().write('S');
					socket.getOutputStream().flush();
					try (SSLSocket ssl = (SSLSocket) tls.getSocketFactory().createSocket(socket, null,
							socket.getPort(), true)) {
						ssl.setUseClientMode(false);
						ssl.startHandshake();
						// the client verifies the certificate during the handshake: once it sends anything after
						// the handshake, it has accepted it
						handshake.complete(ssl.getInputStream().read() != -1);
					}
				} catch (IOException e) {
					handshake.complete(false);
				}
			}, "postgres-tls-test-server");
			thread.setDaemon(true);
			thread.start();
		}

		int port() {
			return server.getLocalPort();
		}

		@Override
		public void close() throws IOException {
			server.close();
		}
	}

	/** Whether the client configured for the mode accepts the certificate of the server */
	private static boolean accepted(String mode, String serverCertificate) throws Exception {
		SmallRyeConfig c = config(mode);
		try (TlsServer server = new TlsServer(serverCertificate)) {
			PgConnection.connect(vertx, options(c, server.port())).toCompletionStage().toCompletableFuture()
					.handle((connection, error) -> connection).get(30, TimeUnit.SECONDS);
			return server.handshake.get(30, TimeUnit.SECONDS);
		}
	}

	@Test
	public void verifyFullAcceptsTheServerOfItsCa() throws Exception {
		assertTrue(accepted("verify-full", "server-localhost.p12"));
	}

	@Test
	public void verifyFullRefusesAnotherCa() throws Exception {
		assertFalse(accepted("verify-full", "server-other-ca.p12"));
	}

	@Test
	public void verifyFullRefusesAnotherHostName() throws Exception {
		assertFalse(accepted("verify-full", "server-wrong-name.p12"));
	}

	@Test
	public void verifyCaChecksTheCaNotTheName() throws Exception {
		assertTrue(accepted("verify-ca", "server-wrong-name.p12"));
		assertFalse(accepted("verify-ca", "server-other-ca.p12"));
	}

	@Test
	public void requireStillConnectsAsToday() throws Exception {
		// the platform's Postgres has a certificate the broker cannot check
		assertTrue(accepted("require", "server-other-ca.p12"));
		assertEquals("postgresql://acid-test:5432/ngb?sslmode=require",
				config("require").getValue("quarkus.datasource.reactive.url", String.class));
	}
}
