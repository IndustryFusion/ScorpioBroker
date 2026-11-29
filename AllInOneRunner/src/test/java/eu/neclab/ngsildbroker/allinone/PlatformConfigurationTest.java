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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

import org.junit.jupiter.api.Test;

import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.config.SysPropConfigSource;

/**
 * The all-in-one runner takes its settings from the variables the platform's chart sets
 * (contracts/context-broker: The broker runs with the platform's configuration), and still from upstream's.
 */
public class PlatformConfigurationTest {

	/** The variables of helm/charts/scorpio/templates/scorpio-aaio.yaml with the chart's values */
	static Map<String, String> chart() {
		Map<String, String> env = new HashMap<>();
		env.put("CLIENT_ID", "scorpio");
		env.put("REALM", "iff");
		env.put("POSTGRES_PORT", "5432");
		env.put("KEYCLOAK_SERVER_URL", "http://keycloak.local/auth/");
		env.put("POSTGRES_SERVICE", "acid-test");
		env.put("POSTGRES_PASSWORD", "secret");
		env.put("POSTGRES_DBNAME", "ngb");
		env.put("SSL_REQUIRED", "none");
		env.put("KAFKA_PORT", "9092");
		env.put("KAFKA_BROKERS", "my-cluster-kafka-brokers");
		env.put("KAFKA_BOOTSTRAP", "my-cluster-kafka-brokers");
		env.put("ENTITY_TOPIC", "scorpio.entity");
		env.put("REGISTRY_TOPIC", "scorpio.registry");
		env.put("TEMPORAL_TOPIC", "scorpio.temporal");
		env.put("SUB_ALIVE_TOPIC", "scorpio.sub.alive");
		env.put("SUB_SYNC_TOPIC", "scorpio.sub.sync");
		return env;
	}

	static SmallRyeConfig config(Map<String, String> env) throws IOException {
		ClassLoader cl = PlatformConfigurationTest.class.getClassLoader();
		return new SmallRyeConfigBuilder().addDefaultInterceptors()
				.withSources(new PropertiesConfigSource(cl.getResource("application.properties"), 250))
				.withSources(new PropertiesConfigSource(cl.getResource("application-kafka.properties"), 260))
				.withSources(new EnvConfigSource(env, 300))
				// the system properties, as Quarkus has them (user.home)
				.withSources(new SysPropConfigSource()).build();
	}

	@Test
	public void chartVariables() throws IOException {
		SmallRyeConfig c = config(chart());
		assertEquals("jdbc:postgresql://acid-test:5432/ngb?ApplicationName=aio-runner&sslmode=require",
				c.getValue("quarkus.datasource.jdbc.url", String.class));
		assertEquals("postgresql://acid-test:5432/ngb?sslmode=require",
				c.getValue("quarkus.datasource.reactive.url", String.class));
		// require, the default: encrypted, the certificate not checked, as before (#18)
		assertEquals("true", c.getValue("quarkus.datasource.reactive.trust-all", String.class));
		assertEquals("NONE", c.getValue("quarkus.datasource.reactive.hostname-verification-algorithm", String.class));
		assertEquals(false, c.getValue("quarkus.datasource.reactive.trust-certificate-pem", Boolean.class));
		// without POSTGRES_SSLROOTCERT the CA is where libpq and JDBC look for it by default
		assertEquals(System.getProperty("user.home") + "/.postgresql/root.crt",
				c.getValue("quarkus.datasource.jdbc.additional-jdbc-properties.sslrootcert", String.class));
		assertEquals("ngb", c.getValue("quarkus.datasource.username", String.class));
		assertEquals("secret", c.getValue("quarkus.datasource.password", String.class));
		assertEquals("my-cluster-kafka-brokers:9092", c.getValue("kafka.bootstrap.servers", String.class));
		assertEquals("scorpio.entity", c.getValue("scorpio.topics.entity", String.class));
		assertEquals("scorpio.registry", c.getValue("scorpio.topics.registry", String.class));
		assertEquals("scorpio.temporal", c.getValue("scorpio.topics.temporal", String.class));
		assertEquals("scorpio.sub.alive", c.getValue("scorpio.topics.subalive", String.class));
		assertEquals("scorpio.sub.sync", c.getValue("scorpio.topics.subsync", String.class));
		assertEquals("HIST_SUB_SYNC", c.getValue("scorpio.topics.histsync", String.class));
		assertEquals("scorpio.entity", c.getValue("mp.messaging.outgoing.entity.topic", String.class));
		assertEquals("http://keycloak.local/auth/realms/iff", c.getValue("quarkus.oidc.auth-server-url", String.class));
		assertEquals("scorpio", c.getValue("quarkus.oidc.client-id", String.class));
		assertEquals("none", c.getValue("quarkus.oidc.tls.verification", String.class));
	}

	/** The light stack of the OPC UA chain test sets the user, and a TLS mode can be chosen */
	@Test
	public void userAndSslMode() throws IOException {
		Map<String, String> env = chart();
		env.put("POSTGRES_USER", "dbowner");
		env.put("POSTGRES_SSLMODE", "verify-full");
		SmallRyeConfig c = config(env);
		assertEquals("dbowner", c.getValue("quarkus.datasource.username", String.class));
		assertEquals("postgresql://acid-test:5432/ngb?sslmode=verify-full",
				c.getValue("quarkus.datasource.reactive.url", String.class));
		env.put("POSTGRES_USERNAME", "owner2");
		assertEquals("owner2", config(env).getValue("quarkus.datasource.username", String.class));
	}

	/**
	 * POSTGRES_SSLMODE means on the reactive pool what it means for JDBC (#18): verify-ca checks the certificate
	 * against the CA in POSTGRES_SSLROOTCERT, verify-full its host name too; the modes without verification
	 * keep trust-all
	 */
	@Test
	public void sslModesOfTheReactivePool() throws IOException {
		Map<String, String> env = chart();
		env.put("POSTGRES_SSLROOTCERT", "/etc/postgres-ca/ca.pem");
		for (String mode : new String[] { "disable", "allow", "prefer", "require" }) {
			env.put("POSTGRES_SSLMODE", mode);
			SmallRyeConfig c = config(env);
			assertEquals(true, c.getValue("quarkus.datasource.reactive.trust-all", Boolean.class), mode);
			assertEquals("NONE", c.getValue("quarkus.datasource.reactive.hostname-verification-algorithm",
					String.class), mode);
			assertEquals(false, c.getValue("quarkus.datasource.reactive.trust-certificate-pem", Boolean.class), mode);
			// Quarkus applies PEM trust certificates whenever some are given, also with trust-certificate-pem off:
			// then it would read a CA these modes do not use, and stop without one
			assertEquals(false, c.getOptionalValues("quarkus.datasource.reactive.trust-certificate-pem.certs",
					String.class).isPresent(), mode);
		}
		for (String mode : new String[] { "verify-ca", "verify-full" }) {
			env.put("POSTGRES_SSLMODE", mode);
			SmallRyeConfig c = config(env);
			assertEquals(false, c.getValue("quarkus.datasource.reactive.trust-all", Boolean.class), mode);
			assertEquals(mode.equals("verify-full") ? "HTTPS" : "NONE",
					c.getValue("quarkus.datasource.reactive.hostname-verification-algorithm", String.class), mode);
			assertEquals(true, c.getValue("quarkus.datasource.reactive.trust-certificate-pem", Boolean.class), mode);
			assertEquals(List.of("/etc/postgres-ca/ca.pem"),
					c.getValues("quarkus.datasource.reactive.trust-certificate-pem.certs", String.class), mode);
			assertEquals("/etc/postgres-ca/ca.pem",
					c.getValue("quarkus.datasource.jdbc.additional-jdbc-properties.sslrootcert", String.class), mode);
		}
	}

	/** Optional properties of Quarkus, for which the empty string means absent */
	private static final Set<String> OPTIONAL = Set.of("quarkus.datasource.reactive.trust-certificate-pem.certs");

	/**
	 * No Quarkus property resolves to the empty string unless Quarkus reads it as an optional value: a required one
	 * stops it at the start ("SRCFG00040 ... defined as the empty String"), which a lookup in a test reads as absent.
	 * With the chart's variables, and with every TLS mode
	 */
	@Test
	public void noQuarkusPropertyIsEmpty() throws IOException {
		Map<String, String> env = chart();
		for (String mode : new String[] { null, "disable", "require", "verify-ca", "verify-full" }) {
			if (mode != null) {
				env.put("POSTGRES_SSLMODE", mode);
			}
			SmallRyeConfig c = config(env);
			for (String name : c.getPropertyNames()) {
				if (!name.startsWith("quarkus.") || OPTIONAL.contains(name)) {
					continue;
				}
				String value;
				try {
					value = c.getConfigValue(name).getValue();
				} catch (NoSuchElementException e) {
					continue; // an expression without a value: a property this mode does not set
				}
				assertNotEquals("", value, name + " with POSTGRES_SSLMODE=" + mode);
			}
		}
	}

	/** A mode the broker does not know stops it at the start, instead of connecting without the checks it asks for */
	@Test
	public void unknownSslMode() throws IOException {
		Map<String, String> env = chart();
		env.put("POSTGRES_SSLMODE", "verify-everything");
		SmallRyeConfig c = config(env);
		assertThrows(NoSuchElementException.class,
				() -> c.getValue("quarkus.datasource.reactive.trust-all", Boolean.class));
	}

	/**
	 * The history managers record no entity change unless SCORPIO_HISTORY_AUTORECORDING asks for it: the platform
	 * does not use the temporal API (contracts/context-broker: What the platform doesn't rely on), and recording
	 * every change grows the temporal tables without bound
	 */
	@Test
	public void noHistoryRecordingByDefault() throws IOException {
		assertEquals(false, config(chart()).getValue("scorpio.history.autorecording", Boolean.class));
		Map<String, String> env = chart();
		env.put("SCORPIO_HISTORY_AUTORECORDING", "true");
		assertEquals(true, config(env).getValue("scorpio.history.autorecording", Boolean.class));
	}

	/** Upstream's variable names keep working where the platform's are not set */
	@Test
	public void upstreamVariables() throws IOException {
		Map<String, String> env = new HashMap<>();
		env.put("DBHOST", "pg");
		env.put("DBPORT", "5433");
		env.put("DBUSER", "u");
		env.put("DBPASS", "p");
		env.put("DBNAME", "db");
		env.put("BUSHOST", "kafka");
		env.put("BUSPORT", "9093");
		SmallRyeConfig c = config(env);
		assertEquals("jdbc:postgresql://pg:5433/db?ApplicationName=aio-runner&sslmode=require",
				c.getValue("quarkus.datasource.jdbc.url", String.class));
		assertEquals("u", c.getValue("quarkus.datasource.username", String.class));
		assertEquals("p", c.getValue("quarkus.datasource.password", String.class));
		assertEquals("kafka:9093", c.getValue("kafka.bootstrap.servers", String.class));
		assertEquals("ENTITY", c.getValue("scorpio.topics.entity", String.class));
	}
}
