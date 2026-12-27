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

/** The SASL mechanisms the panel can log in with. */
public enum SaslMechanism {
	PLAIN("PLAIN"),
	SCRAM_SHA_256("SCRAM-SHA-256"),
	SCRAM_SHA_512("SCRAM-SHA-512"),
	/** OAuth 2 client credentials: the user is the client id, the secret the client secret. */
	OAUTHBEARER("OAUTHBEARER");

	private final String kafkaName;

	SaslMechanism(String kafkaName) {
		this.kafkaName = kafkaName;
	}

	/** The value of {@code sasl.mechanism}. */
	public String kafkaName() {
		return kafkaName;
	}
}
