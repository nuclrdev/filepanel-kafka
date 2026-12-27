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
package dev.nuclr.plugin.core.panel.kafka.resource;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.OpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import dev.nuclr.platform.plugin.NuclrResource;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;

/**
 * A node in the virtual tree. Always {@code path == null}, per the SDK contract for
 * remote resources.
 *
 * <p>A message carries its content, read when its folder was listed, so what opens
 * under the name {@code 3-1042.json} is exactly the message that was at partition 3,
 * offset 1042. The other files are lazy: their lookup runs when the file is first
 * opened, never when the folder is listed, so entering a folder costs nothing and a
 * lookup this user may not make cannot break the listing. Their size is unknown until
 * then, and a length of 0 here does not mean "empty".
 *
 * <p>Not a Lombok {@code @Data} class: {@link NuclrResource} defines equality by
 * {@code uuid} alone, and a generated {@code equals} would shadow that.
 */
public final class KafkaResource extends NuclrResource {

	private static final long serialVersionUID = 1L;

	private static final String SCHEME = "kafka-explorer://";

	private final ResourceKind kind;

	private String profileId;
	private String topic;
	private byte[] content;
	/** Produces the content on first open. Not serialised: a copy that travelled has only what it loaded. */
	private transient Supplier<String> loader;

	private KafkaResource(ResourceKind kind) {
		super(null);
		this.kind = kind;
	}

	public ResourceKind getKind() {
		return kind;
	}

	public String getProfileId() {
		return profileId;
	}

	public String getTopic() {
		return topic;
	}

	@Override
	public InputStream openInputStream(OpenOption... options) throws Exception {
		byte[] bytes = bytes();
		if (bytes == null) {
			return super.openInputStream(options);
		}
		return new ByteArrayInputStream(bytes);
	}

	private synchronized byte[] bytes() {
		if (content == null && loader != null) {
			content = loader.get().getBytes(StandardCharsets.UTF_8);
			setLength(content.length);
			getMetadata().put("Size", humanSize(content.length));
		}
		return content;
	}

	// ------------------------------------------------------------------
	// Factories
	// ------------------------------------------------------------------

	public static KafkaResource explorerRoot() {
		var r = new KafkaResource(ResourceKind.EXPLORER_ROOT);
		r.setUuid(SCHEME);
		r.setFullPath(SCHEME);
		r.setName("Kafka Explorer");
		r.setFolder(true);
		return r;
	}

	public static KafkaResource connection(KafkaConnectionProfile profile) {
		var r = new KafkaResource(ResourceKind.CONNECTION);
		r.profileId = profile.getId();
		r.setUuid(SCHEME + profile.getId());
		r.setFullPath(profile.getName());
		r.setName(profile.getName());
		r.setFolder(true);
		r.getMetadata().put("Name", profile.getName());
		r.getMetadata().put("Servers", profile.displayTarget());
		return r;
	}

	/** A connection known only by id, for a {@code ..} entry. */
	public static KafkaResource connection(String profileId, String name) {
		var r = new KafkaResource(ResourceKind.CONNECTION);
		r.profileId = profileId;
		r.setUuid(SCHEME + profileId);
		r.setFullPath(name);
		r.setName(name);
		r.setFolder(true);
		return r;
	}

	public static KafkaResource topics(String profileId) {
		return folder(ResourceKind.TOPICS, profileId, null, "topics", "topics");
	}

	public static KafkaResource groups(String profileId) {
		return folder(ResourceKind.GROUPS, profileId, null, "groups", "groups");
	}

	public static KafkaResource topic(String profileId, String topic) {
		return folder(ResourceKind.TOPIC, profileId, topic, "topics/" + topic, topic);
	}

	public static KafkaResource messages(String profileId, String topic) {
		return folder(ResourceKind.MESSAGES, profileId, topic, "topics/" + topic + "/messages", "messages");
	}

	private static KafkaResource folder(ResourceKind kind, String profileId, String topic, String path, String name) {
		var r = new KafkaResource(kind);
		r.profileId = profileId;
		r.topic = topic;
		r.setUuid(SCHEME + profileId + "/" + path);
		r.setFullPath(path);
		r.setName(name);
		r.setFolder(true);
		r.getMetadata().put("Name", name);
		return r;
	}

	/**
	 * A virtual file whose content is looked up when it is first opened.
	 *
	 * @param folder the path of the folder it is in, e.g. {@code topics/orders}; empty for the connection itself
	 */
	public static KafkaResource file(String profileId, String topic, String folder, String fileName,
			Supplier<String> loader) {
		var r = new KafkaResource(ResourceKind.FILE);
		r.profileId = profileId;
		r.topic = topic;
		r.loader = loader;
		String path = folder.isEmpty() ? fileName : folder + "/" + fileName;
		r.setUuid(SCHEME + profileId + "/" + path);
		r.setFullPath(path);
		r.setName(fileName);
		r.setFolder(false);
		r.getMetadata().put("Name", fileName);
		r.getMetadata().put("Size", "");
		return r;
	}

	/** One message with its content, named by exactly the partition and offset it was read at. */
	public static KafkaResource message(String profileId, String topic, int partition, long offset, String json,
			String timestamp, String key) {
		var r = new KafkaResource(ResourceKind.MESSAGE);
		r.profileId = profileId;
		r.topic = topic;
		r.content = json.getBytes(StandardCharsets.UTF_8);
		String fileName = messageFileName(partition, offset);
		String path = "topics/" + topic + "/messages/" + fileName;
		r.setUuid(SCHEME + profileId + "/" + path);
		r.setFullPath(path);
		r.setName(fileName);
		r.setFolder(false);
		r.setLength(r.content.length);
		r.getMetadata().put("Name", fileName);
		r.getMetadata().put("Partition", String.valueOf(partition));
		r.getMetadata().put("Offset", String.valueOf(offset));
		r.getMetadata().put("Timestamp", timestamp == null ? "" : timestamp);
		r.getMetadata().put("Key", key == null ? "" : key);
		r.getMetadata().put("Size", humanSize(r.content.length));
		return r;
	}

	public static String messageFileName(int partition, long offset) {
		return partition + "-" + offset + ".json";
	}

	public static KafkaResource limitMarker(String profileId, String topic, String text) {
		var r = new KafkaResource(ResourceKind.LIMIT_MARKER);
		r.profileId = profileId;
		r.topic = topic;
		r.setUuid(SCHEME + profileId + "/topics/" + topic + "/messages/#limit");
		r.setFullPath("");
		r.setName(text);
		r.setFolder(false);
		r.setReadable(false);
		r.getMetadata().put("Name", text);
		return r;
	}

	/** The {@code ..} entry: {@code parent}'s identity under the name {@code ..}. */
	public static KafkaResource parentEntry(KafkaResource parent) {
		var r = new KafkaResource(parent.kind);
		r.profileId = parent.profileId;
		r.topic = parent.topic;
		r.setUuid(parent.getUuid());
		r.setFullPath(parent.getFullPath());
		r.setName("..");
		r.setFolder(true);
		return r;
	}

	/** Characters of a name kept in its file name; a longer one is cut and hashed. */
	static final int MAX_NAME_CHARS = 120;

	private static final Pattern UNSAFE = Pattern.compile("[\\\\/:*?\"<>|\\p{Cntrl}]");

	/** Names Windows keeps for devices, with or without an extension. */
	private static final Pattern RESERVED = Pattern.compile("(?i)(CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9])(\\..*)?");

	/**
	 * The file name of a consumer group: its id plus {@code .json} when that makes a valid
	 * file name as it is. Otherwise characters no file system takes become {@code _}, a
	 * long id is cut, and a hash of the real id is added, so ids differing only in those
	 * characters still get different names.
	 */
	public static String groupFileName(String groupId) {
		String text = groupId == null ? "" : groupId;
		String safe = UNSAFE.matcher(text).replaceAll("_");
		boolean valid = safe.equals(text) && !safe.isBlank() && !safe.endsWith(".") && !safe.endsWith(" ")
				&& !RESERVED.matcher(safe).matches() && safe.length() <= MAX_NAME_CHARS;
		if (valid) {
			return safe + ".json";
		}
		String base = safe.length() > MAX_NAME_CHARS ? safe.substring(0, MAX_NAME_CHARS) : safe;
		return base.strip() + "~" + shortHash(text) + ".json";
	}

	/** A group's name when {@link #groupFileName(String)} is already taken, by an id differing only in case. */
	public static String groupFileNameDistinct(String groupId) {
		String plain = groupFileName(groupId);
		return plain.substring(0, plain.length() - ".json".length()) + "~" + shortHash("#" + groupId) + ".json";
	}

	/** The first 8 hex digits of the text's SHA-256: stable across runs and machines. */
	private static String shortHash(String text) {
		try {
			byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
			return HexFormat.of().formatHex(digest, 0, 4);
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
	}

	public static String humanSize(long bytes) {
		if (bytes < 1024) {
			return bytes + " B";
		}
		String[] units = { "KB", "MB", "GB", "TB", "PB" };
		double value = bytes;
		int unit = -1;
		while (value >= 1024 && unit < units.length - 1) {
			value /= 1024;
			unit++;
		}
		return String.format(Locale.ROOT, "%.1f %s", value, units[unit]);
	}
}
