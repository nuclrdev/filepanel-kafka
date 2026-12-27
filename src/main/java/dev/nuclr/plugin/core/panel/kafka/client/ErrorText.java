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

import java.util.concurrent.ExecutionException;

import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;

/**
 * Says what went wrong in words a person, or an agent, can act on. Every text goes
 * through {@link Redactor}, because Kafka's exceptions can quote the client settings.
 */
public final class ErrorText {

	private ErrorText() {
	}

	public static String describe(Throwable error) {
		Throwable cause = unwrap(error);
		String message = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
		String text;
		if (cause instanceof SaslAuthenticationException) {
			text = "The broker refused the login: " + message + ". Check the user, the password and the SASL mechanism.";
		} else if (cause instanceof SslAuthenticationException) {
			text = "The TLS handshake failed: " + message
					+ ". Check the CA certificate, the client certificate, and that this port really speaks TLS.";
		} else if (cause instanceof AuthenticationException) {
			text = "Authentication failed: " + message;
		} else if (cause instanceof TopicAuthorizationException denied) {
			text = "Not allowed on topic " + (denied.unauthorizedTopics().isEmpty() ? message : denied.unauthorizedTopics())
					+ ": this user needs the Describe and Read permissions (ACLs) on it.";
		} else if (cause instanceof GroupAuthorizationException denied) {
			text = "Not allowed to look at consumer group " + (denied.groupId() == null ? "" : denied.groupId())
					+ ": this user needs the Describe permission (ACL) on the group.";
		} else if (cause instanceof ClusterAuthorizationException) {
			text = "Not allowed: this user lacks a cluster permission (ACL) for this lookup, such as Describe "
					+ "or DescribeConfigs.";
		} else if (cause instanceof UnknownTopicOrPartitionException) {
			text = "The topic or partition does not exist.";
		} else if (cause instanceof GroupIdNotFoundException) {
			text = "There is no such consumer group.";
		} else if (cause instanceof UnsupportedVersionException) {
			text = "The broker is too old for this lookup: " + message;
		} else if (cause instanceof TimeoutException || cause instanceof java.util.concurrent.TimeoutException) {
			text = "No broker answered in time. Either the bootstrap servers cannot be reached, the security "
					+ "protocol does not match the port (plaintext against a TLS listener, or the reverse), or the "
					+ "cluster advertises broker addresses this machine cannot reach (advertised.listeners): the "
					+ "first server answers, then the client is sent to addresses that do not. (" + message + ")";
		} else {
			text = message;
		}
		return Redactor.clean(text);
	}

	/** Whether the broker refused the credentials, so the kept session and its secret should be dropped. */
	public static boolean isAuthenticationFailure(Throwable error) {
		for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause()) {
			if (t instanceof AuthenticationException) {
				return true;
			}
		}
		return false;
	}

	/** The failure itself, out of the wrappers futures and Kafka put around it. */
	public static Throwable unwrap(Throwable error) {
		Throwable t = error;
		while ((t instanceof ExecutionException || t instanceof org.apache.kafka.common.KafkaException wrapped
				&& wrapped.getClass() == org.apache.kafka.common.KafkaException.class) && t.getCause() != null
				&& t.getCause() != t) {
			t = t.getCause();
		}
		return t;
	}
}
