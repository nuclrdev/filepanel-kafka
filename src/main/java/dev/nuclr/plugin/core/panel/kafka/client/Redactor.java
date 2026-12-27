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
package dev.nuclr.plugin.core.panel.kafka.client;

import java.util.regex.Pattern;

/**
 * Takes secrets out of text before it is shown, logged or returned to an agent. Kafka's
 * own exceptions can quote the configuration they failed on, and that configuration
 * holds the password inside {@code sasl.jaas.config}.
 */
public final class Redactor {

	private static final String MASK = "[hidden]";

	private static final Pattern JAAS_SECRET = Pattern.compile(
			"(?i)\\b(password|clientSecret|client_secret|secret|token)\\s*=\\s*(\"(?:[^\"\\\\]|\\\\.)*\"|'[^']*'|[^\\s;,}]+)");
	private static final Pattern CONFIG_SECRET = Pattern.compile(
			"(?i)\\b(ssl\\.key\\.password|ssl\\.keystore\\.password|ssl\\.truststore\\.password|ssl\\.keystore\\.key"
					+ "|sasl\\.oauthbearer\\.client\\.credentials\\.client\\.secret)\\s*[=:]\\s*\\S+");
	private static final Pattern JAAS_CONFIG = Pattern.compile("(?i)(sasl\\.jaas\\.config\\s*[=:]\\s*)[^\\n]*");
	private static final Pattern PRIVATE_KEY = Pattern.compile(
			"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(-----END [A-Z ]*PRIVATE KEY-----|\\z)", Pattern.DOTALL);
	private static final Pattern URL_USER_INFO = Pattern.compile("(?i)\\b([a-z][a-z0-9+.-]*://)[^/\\s@]+@");
	private static final Pattern AUTH_HEADER = Pattern.compile("(?i)\\b(Basic|Bearer)\\s+[A-Za-z0-9+/=._~-]{6,}");

	private Redactor() {
	}

	public static String clean(String text) {
		if (text == null || text.isEmpty()) {
			return text;
		}
		String out = PRIVATE_KEY.matcher(text).replaceAll(MASK);
		out = JAAS_CONFIG.matcher(out).replaceAll("$1" + MASK);
		out = CONFIG_SECRET.matcher(out).replaceAll("$1=" + MASK);
		out = JAAS_SECRET.matcher(out).replaceAll("$1=" + MASK);
		out = URL_USER_INFO.matcher(out).replaceAll("$1" + MASK + "@");
		out = AUTH_HEADER.matcher(out).replaceAll("$1 " + MASK);
		return out;
	}
}
