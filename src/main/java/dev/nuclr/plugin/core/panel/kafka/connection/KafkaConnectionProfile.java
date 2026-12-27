/*

	Copyright 2026 Sergio, Nuclr (https://nuclr.dev)

	Licensed under the Apache License, Version 2.0 (the "License");
	you may not use this file except in compliance with the License.
	You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

	Unless required by applicable law or agreed to in writing, software
	distributed under the License is distributed on an "AS IS" BASIS,
	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
	See the License for the specific language governing permissions and
	limitations under the License.

*/
package dev.nuclr.plugin.core.panel.kafka.connection;

import java.io.Serializable;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * A saved Kafka connection's non-secret metadata, persisted as JSON by
 * {@link ConnectionProfileStore}. No password, client secret or token is ever a field
 * here (see {@link CredentialStore}).
 *
 * <p>Derived values are plain methods without a {@code get} prefix, so they are not
 * mistaken for properties when the profile is written as JSON.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class KafkaConnectionProfile implements Serializable {

	private static final long serialVersionUID = 1L;

	private String id;

	private String name;

	/** {@code host:port,host:port}: any brokers of the cluster. */
	private String bootstrapServers;

	@Builder.Default
	private SecurityProtocol securityProtocol = SecurityProtocol.PLAINTEXT;

	@Builder.Default
	private SaslMechanism saslMechanism = SaslMechanism.PLAIN;

	/** The SASL user; for OAUTHBEARER the client id. */
	private String username;

	/** OAUTHBEARER: the identity provider's token endpoint. */
	private String oauthTokenEndpoint;

	/** OAUTHBEARER: the scope to ask for; blank for none. */
	private String oauthScope;

	/** A PEM file with the CA certificates to trust instead of the system ones. */
	private String tlsCaFile;

	/** The client certificate for mutual TLS: a PEM file with the certificate and its key, or a .p12 / .pfx file. */
	private String tlsCertificateFile;

	/** Accept a certificate issued to another host name. */
	private boolean tlsAllowInvalidHostnames;

	/** Read with {@code read_uncommitted}: show messages of open and aborted transactions too. */
	private boolean showUncommitted;

	/** The schema registry's base URL; blank for none. Never carries a user or password. */
	private String registryUrl;

	@Builder.Default
	private RegistryAuth registryAuth = RegistryAuth.NONE;

	/** Schema registry user or API key, for {@link RegistryAuth#BASIC}. */
	private String registryUsername;

	public SecurityProtocol effectiveProtocol() {
		return securityProtocol == null ? SecurityProtocol.PLAINTEXT : securityProtocol;
	}

	public SaslMechanism effectiveMechanism() {
		return saslMechanism == null ? SaslMechanism.PLAIN : saslMechanism;
	}

	public RegistryAuth effectiveRegistryAuth() {
		return registryAuth == null ? RegistryAuth.NONE : registryAuth;
	}

	/** Shown in the explorer root's Servers column: the brokers, never credentials. */
	public String displayTarget() {
		return bootstrapServers == null ? "" : bootstrapServers.trim();
	}

	/** Whether connecting should ask for the SASL password or client secret when none is stored. */
	public boolean needsSecret() {
		return effectiveProtocol().sasl();
	}

	public boolean hasClientCertificate() {
		return effectiveProtocol().tls() && !isBlank(tlsCertificateFile);
	}

	public boolean hasRegistry() {
		return !isBlank(registryUrl);
	}

	/** Whether the registry is logged in to with a stored secret. */
	public boolean registryTakesSecret() {
		return hasRegistry() && effectiveRegistryAuth() != RegistryAuth.NONE;
	}

	/** {@code read_committed} or {@code read_uncommitted}, as {@code isolation.level} takes it. */
	public String isolationLevel() {
		return showUncommitted ? "read_uncommitted" : "read_committed";
	}

	static boolean isBlank(String text) {
		return text == null || text.isBlank();
	}
}
