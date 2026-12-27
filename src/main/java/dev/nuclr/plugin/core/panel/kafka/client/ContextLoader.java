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

import java.util.concurrent.Callable;

/**
 * Runs code with the plugin's class loader as the thread's context class loader.
 *
 * <p>Kafka finds its login modules, callback handlers and deserializers by name through
 * the context class loader. Inside Commander that is the host's loader, which cannot
 * see the Kafka classes shipped in this plugin's {@code lib/}, so every client is
 * created through here.
 */
public final class ContextLoader {

	private ContextLoader() {
	}

	public static <T> T call(Callable<T> work) throws Exception {
		Thread thread = Thread.currentThread();
		ClassLoader before = thread.getContextClassLoader();
		thread.setContextClassLoader(ContextLoader.class.getClassLoader());
		try {
			return work.call();
		} finally {
			thread.setContextClassLoader(before);
		}
	}
}
