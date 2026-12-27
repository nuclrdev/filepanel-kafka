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

/** Kafka's {@code security.protocol}: whether the connection is encrypted and whether it logs in. */
public enum SecurityProtocol {
	PLAINTEXT(false, false),
	SSL(true, false),
	SASL_PLAINTEXT(false, true),
	SASL_SSL(true, true);

	private final boolean tls;
	private final boolean sasl;

	SecurityProtocol(boolean tls, boolean sasl) {
		this.tls = tls;
		this.sasl = sasl;
	}

	public boolean tls() {
		return tls;
	}

	public boolean sasl() {
		return sasl;
	}
}
