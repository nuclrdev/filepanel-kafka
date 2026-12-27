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
package dev.nuclr.plugin.core.panel.kafka.panel;

import static dev.nuclr.plugin.core.panel.kafka.Messages.tr;

import java.awt.BorderLayout;
import java.awt.Component;
import java.awt.FlowLayout;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;
import java.awt.Window;
import java.awt.event.KeyEvent;
import java.util.Locale;

import javax.swing.BorderFactory;
import javax.swing.DefaultListCellRenderer;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JDialog;
import javax.swing.JFileChooser;
import javax.swing.JLabel;
import javax.swing.JList;
import javax.swing.JPanel;
import javax.swing.JPasswordField;
import javax.swing.JScrollPane;
import javax.swing.JTabbedPane;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.KeyStroke;
import javax.swing.ScrollPaneConstants;
import javax.swing.SwingUtilities;

import dev.nuclr.plugin.core.panel.kafka.connection.ClientConfig;
import dev.nuclr.plugin.core.panel.kafka.connection.KafkaConnectionProfile;
import dev.nuclr.plugin.core.panel.kafka.connection.RegistryAuth;
import dev.nuclr.plugin.core.panel.kafka.connection.SaslMechanism;
import dev.nuclr.plugin.core.panel.kafka.connection.SecurityProtocol;
import dev.nuclr.plugin.core.panel.kafka.registry.HttpSchemaRegistry;

/** F7 "New Connection..." / F4 "Edit Connection..." form. Esc closes it. */
public final class ConnectionEditorDialog extends JDialog {

	private static final long serialVersionUID = 1L;

	/**
	 * Each secret is what was typed, or {@code null} when its box was left blank (on an
	 * edit: keep the stored one, unless its Remember box was unticked).
	 */
	public record Result(KafkaConnectionProfile profile, String secret, boolean rememberSecret, String tlsSecret,
			boolean rememberTlsSecret, String registrySecret, boolean rememberRegistrySecret) {
	}

	/** Which secrets the connection being edited has stored. */
	public record Stored(boolean secret, boolean tlsSecret, boolean registrySecret) {

		static final Stored NONE = new Stored(false, false, false);
	}

	/** Tries a connection without saving it; returns the text to show, or throws with the failure. */
	@FunctionalInterface
	public interface Tester {
		String test(KafkaConnectionProfile profile, ClientConfig.Secrets typed) throws Exception;
	}

	// Connection tab
	private final JTextField nameField = new JTextField(36);
	private final JTextField serversField = new JTextField(36);
	private final JComboBox<SecurityProtocol> protocolCombo = new JComboBox<>(SecurityProtocol.values());
	private final JComboBox<SaslMechanism> mechanismCombo = new JComboBox<>(SaslMechanism.values());
	private final JLabel usernameLabel = new JLabel();
	private final JTextField usernameField = new JTextField(20);
	private final JLabel secretLabel = new JLabel();
	private final JPasswordField secretField = new JPasswordField(20);
	private final JCheckBox rememberBox = new JCheckBox(tr("secret.remember"), true);
	private final JTextField tokenEndpointField = new JTextField(28);
	private final JTextField scopeField = new JTextField(20);
	private final JCheckBox uncommittedBox = new JCheckBox(tr("editor.uncommitted"));

	// TLS tab
	private final JTextField caField = new JTextField(26);
	private final JTextField certificateField = new JTextField(26);
	private final JPasswordField certificatePasswordField = new JPasswordField(20);
	private final JCheckBox rememberCertificatePasswordBox = new JCheckBox(tr("secret.remember"), true);
	private final JCheckBox invalidHostnamesBox = new JCheckBox(tr("editor.tls.invalid.hostnames"));
	private final JLabel tlsHint = hint(tr("editor.tls.hint"));

	// Schema registry tab
	private final JTextField registryUrlField = new JTextField(30);
	private final JComboBox<RegistryAuth> registryAuthCombo = new JComboBox<>(RegistryAuth.values());
	private final JTextField registryUsernameField = new JTextField(20);
	private final JLabel registrySecretLabel = new JLabel();
	private final JPasswordField registrySecretField = new JPasswordField(20);
	private final JCheckBox rememberRegistryBox = new JCheckBox(tr("secret.remember"), true);

	private final JTextArea statusArea = new JTextArea(3, 1);
	private final JButton testButton = new JButton(tr("editor.test"));

	private final Tester tester;
	private String idBeingEdited;
	private Result result;

	private ConnectionEditorDialog(Window owner, String title, Tester tester) {
		super(owner, title, ModalityType.APPLICATION_MODAL);
		this.tester = tester;
		buildUi();
	}

	public static Result showNew(Window owner, Tester tester) {
		var dialog = new ConnectionEditorDialog(owner, tr("editor.title.new"), tester);
		dialog.serversField.setText("localhost:9092");
		dialog.onProtocolChanged();
		dialog.onRegistryChanged();
		dialog.setVisible(true);
		return dialog.result;
	}

	public static Result showEdit(Window owner, KafkaConnectionProfile existing, Stored stored, Tester tester) {
		var dialog = new ConnectionEditorDialog(owner, tr("editor.title.edit"), tester);
		dialog.populateFrom(existing, stored == null ? Stored.NONE : stored);
		dialog.setVisible(true);
		return dialog.result;
	}

	private void populateFrom(KafkaConnectionProfile p, Stored stored) {
		idBeingEdited = p.getId();
		nameField.setText(p.getName());
		serversField.setText(p.getBootstrapServers());
		protocolCombo.setSelectedItem(p.effectiveProtocol());
		mechanismCombo.setSelectedItem(p.effectiveMechanism());
		usernameField.setText(p.getUsername());
		tokenEndpointField.setText(p.getOauthTokenEndpoint());
		scopeField.setText(p.getOauthScope());
		uncommittedBox.setSelected(p.isShowUncommitted());
		rememberBox.setSelected(stored.secret() || !p.needsSecret());
		keepTooltip(secretField, stored.secret());

		caField.setText(p.getTlsCaFile());
		certificateField.setText(p.getTlsCertificateFile());
		invalidHostnamesBox.setSelected(p.isTlsAllowInvalidHostnames());
		rememberCertificatePasswordBox.setSelected(stored.tlsSecret() || !p.hasClientCertificate());
		keepTooltip(certificatePasswordField, stored.tlsSecret());

		registryUrlField.setText(p.getRegistryUrl());
		registryAuthCombo.setSelectedItem(p.effectiveRegistryAuth());
		registryUsernameField.setText(p.getRegistryUsername());
		rememberRegistryBox.setSelected(stored.registrySecret() || !p.registryTakesSecret());
		keepTooltip(registrySecretField, stored.registrySecret());

		onProtocolChanged();
		onRegistryChanged();
	}

	private static void keepTooltip(JPasswordField field, boolean stored) {
		if (stored) {
			field.setToolTipText(tr("editor.secret.keep.tooltip"));
		}
	}

	// ------------------------------------------------------------------
	// Layout
	// ------------------------------------------------------------------

	private void buildUi() {
		protocolCombo.setRenderer(labels(value -> value instanceof SecurityProtocol type
				? tr("protocol." + type.name().toLowerCase(Locale.ROOT)) : value));
		mechanismCombo.setRenderer(labels(value -> value instanceof SaslMechanism type
				? tr("mechanism." + type.name().toLowerCase(Locale.ROOT)) : value));
		registryAuthCombo.setRenderer(labels(value -> value instanceof RegistryAuth type
				? tr("registry.auth." + type.name().toLowerCase(Locale.ROOT)) : value));
		protocolCombo.addActionListener(e -> onProtocolChanged());
		mechanismCombo.addActionListener(e -> onProtocolChanged());
		registryAuthCombo.addActionListener(e -> onRegistryChanged());
		testButton.addActionListener(e -> runTest());

		nameField.setToolTipText(tr("editor.name.tooltip"));
		serversField.setToolTipText(tr("editor.servers.tooltip"));
		tokenEndpointField.setToolTipText(tr("editor.token.endpoint.tooltip"));
		scopeField.setToolTipText(tr("editor.scope.tooltip"));
		uncommittedBox.setToolTipText(tr("editor.uncommitted.tooltip"));
		caField.setToolTipText(tr("editor.tls.ca.tooltip"));
		certificateField.setToolTipText(tr("editor.tls.certificate.tooltip"));
		certificatePasswordField.setToolTipText(tr("editor.tls.certificate.password.tooltip"));
		invalidHostnamesBox.setToolTipText(tr("editor.tls.invalid.hostnames.tooltip"));
		registryUrlField.setToolTipText(tr("editor.registry.url.tooltip"));

		var connection = form();
		int row = 0;
		row = addRow(connection, row, new JLabel(tr("editor.name")), nameField);
		row = addRow(connection, row, new JLabel(tr("editor.servers")), serversField);
		row = addRow(connection, row, null, hint(tr("editor.servers.hint")));
		row = addRow(connection, row, new JLabel(tr("editor.protocol")), protocolCombo);
		row = addRow(connection, row, new JLabel(tr("editor.mechanism")), mechanismCombo);
		row = addRow(connection, row, usernameLabel, usernameField);
		row = addRow(connection, row, secretLabel, secretField);
		row = addRow(connection, row, null, rememberBox);
		row = addRow(connection, row, new JLabel(tr("editor.token.endpoint")), tokenEndpointField);
		row = addRow(connection, row, new JLabel(tr("editor.scope")), scopeField);
		addRow(connection, row, null, uncommittedBox);

		var tls = form();
		row = 0;
		row = addRow(tls, row, null, tlsHint);
		row = addRow(tls, row, new JLabel(tr("editor.tls.ca")), withBrowse(caField, tr("editor.tls.ca")));
		row = addRow(tls, row, new JLabel(tr("editor.tls.certificate")),
				withBrowse(certificateField, tr("editor.tls.certificate")));
		row = addRow(tls, row, new JLabel(tr("editor.tls.certificate.password")), certificatePasswordField);
		row = addRow(tls, row, null, rememberCertificatePasswordBox);
		addRow(tls, row, null, invalidHostnamesBox);

		var registry = form();
		row = 0;
		row = addRow(registry, row, new JLabel(tr("editor.registry.url")), registryUrlField);
		row = addRow(registry, row, null, hint(tr("editor.registry.hint")));
		row = addRow(registry, row, new JLabel(tr("editor.registry.auth")), registryAuthCombo);
		row = addRow(registry, row, new JLabel(tr("editor.registry.username")), registryUsernameField);
		row = addRow(registry, row, registrySecretLabel, registrySecretField);
		addRow(registry, row, null, rememberRegistryBox);

		var tabs = new JTabbedPane();
		tabs.addTab(tr("editor.tab.connection"), top(connection));
		tabs.addTab(tr("editor.tab.tls"), top(tls));
		tabs.addTab(tr("editor.tab.registry"), top(registry));

		statusArea.setEditable(false);
		statusArea.setLineWrap(true);
		statusArea.setWrapStyleWord(true);
		statusArea.setOpaque(false);
		var statusScroll = new JScrollPane(statusArea, ScrollPaneConstants.VERTICAL_SCROLLBAR_AS_NEEDED,
				ScrollPaneConstants.HORIZONTAL_SCROLLBAR_NEVER);
		statusScroll.setBorder(BorderFactory.createEmptyBorder(0, 10, 0, 10));

		var ok = new JButton(tr("common.ok"));
		var cancel = new JButton(tr("common.cancel"));
		ok.addActionListener(e -> onOk());
		cancel.addActionListener(e -> dispose());
		var buttons = new JPanel(new FlowLayout(FlowLayout.RIGHT));
		buttons.add(testButton);
		buttons.add(ok);
		buttons.add(cancel);

		var south = new JPanel(new BorderLayout());
		south.add(statusScroll, BorderLayout.CENTER);
		south.add(buttons, BorderLayout.SOUTH);

		var content = new JPanel(new BorderLayout());
		content.setBorder(BorderFactory.createEmptyBorder(8, 8, 0, 8));
		content.add(tabs, BorderLayout.CENTER);
		content.add(south, BorderLayout.SOUTH);
		setContentPane(content);
		getRootPane().setDefaultButton(ok);
		getRootPane().registerKeyboardAction(e -> dispose(), KeyStroke.getKeyStroke(KeyEvent.VK_ESCAPE, 0),
				JComponent.WHEN_IN_FOCUSED_WINDOW);
		setDefaultCloseOperation(DISPOSE_ON_CLOSE);
		pack();
		setResizable(false);
		setLocationRelativeTo(getOwner());
	}

	private interface Labeler {
		Object label(Object value);
	}

	private static DefaultListCellRenderer labels(Labeler labeler) {
		return new DefaultListCellRenderer() {
			private static final long serialVersionUID = 1L;

			@Override
			public Component getListCellRendererComponent(JList<?> list, Object value, int index, boolean selected,
					boolean focus) {
				return super.getListCellRendererComponent(list, labeler.label(value), index, selected, focus);
			}
		};
	}

	private static JPanel form() {
		var form = new JPanel(new GridBagLayout());
		form.setBorder(BorderFactory.createEmptyBorder(10, 10, 6, 10));
		return form;
	}

	/** Keeps a short form at the top of its tab rather than centred in it. */
	private static JPanel top(JPanel form) {
		var wrapper = new JPanel(new BorderLayout());
		wrapper.add(form, BorderLayout.NORTH);
		return wrapper;
	}

	private static JLabel hint(String text) {
		var label = new JLabel("<html><div style='width:300px'>" + text + "</div></html>");
		label.setEnabled(false);
		return label;
	}

	private JPanel withBrowse(JTextField field, String title) {
		var browse = new JButton(tr("editor.browse"));
		browse.addActionListener(e -> browse(field, title));
		field.addPropertyChangeListener("enabled", e -> browse.setEnabled(field.isEnabled()));
		var row = new JPanel(new BorderLayout(4, 0));
		row.add(field, BorderLayout.CENTER);
		row.add(browse, BorderLayout.EAST);
		return row;
	}

	private void browse(JTextField field, String title) {
		var chooser = new JFileChooser();
		chooser.setDialogTitle(title.replace(":", ""));
		if (chooser.showOpenDialog(this) == JFileChooser.APPROVE_OPTION) {
			field.setText(chooser.getSelectedFile().getAbsolutePath());
		}
	}

	private static int addRow(JPanel form, int row, JLabel label, JComponent field) {
		var c = new GridBagConstraints();
		c.gridy = row;
		c.insets = new Insets(3, 3, 3, 3);
		c.anchor = GridBagConstraints.WEST;
		if (label != null) {
			c.gridx = 0;
			form.add(label, c);
		}
		c.gridx = 1;
		c.fill = GridBagConstraints.HORIZONTAL;
		c.weightx = 1;
		form.add(field, c);
		return row + 1;
	}

	// ------------------------------------------------------------------
	// Behaviour
	// ------------------------------------------------------------------

	private SecurityProtocol protocol() {
		SecurityProtocol type = (SecurityProtocol) protocolCombo.getSelectedItem();
		return type == null ? SecurityProtocol.PLAINTEXT : type;
	}

	private SaslMechanism mechanism() {
		SaslMechanism type = (SaslMechanism) mechanismCombo.getSelectedItem();
		return type == null ? SaslMechanism.PLAIN : type;
	}

	private RegistryAuth registryAuth() {
		RegistryAuth type = (RegistryAuth) registryAuthCombo.getSelectedItem();
		return type == null ? RegistryAuth.NONE : type;
	}

	private void onProtocolChanged() {
		SecurityProtocol protocol = protocol();
		boolean sasl = protocol.sasl();
		boolean oauth = sasl && mechanism() == SaslMechanism.OAUTHBEARER;
		mechanismCombo.setEnabled(sasl);
		usernameField.setEnabled(sasl);
		secretField.setEnabled(sasl);
		rememberBox.setEnabled(sasl);
		tokenEndpointField.setEnabled(oauth);
		scopeField.setEnabled(oauth);
		usernameLabel.setText(oauth ? tr("editor.username.oauth") : tr("editor.username"));
		secretLabel.setText(oauth ? tr("editor.secret.oauth") : tr("editor.secret.password"));

		boolean tls = protocol.tls();
		caField.setEnabled(tls);
		certificateField.setEnabled(tls);
		certificatePasswordField.setEnabled(tls);
		rememberCertificatePasswordBox.setEnabled(tls);
		invalidHostnamesBox.setEnabled(tls);
		tlsHint.setVisible(!tls);
	}

	private void onRegistryChanged() {
		RegistryAuth auth = registryAuth();
		registryUsernameField.setEnabled(auth == RegistryAuth.BASIC);
		registrySecretField.setEnabled(auth != RegistryAuth.NONE);
		rememberRegistryBox.setEnabled(auth != RegistryAuth.NONE);
		registrySecretLabel.setText(auth == RegistryAuth.BEARER ? tr("editor.registry.token")
				: tr("editor.registry.password"));
	}

	private KafkaConnectionProfile profileFromForm() {
		String registryUrl = blankToNull(registryUrlField.getText());
		return KafkaConnectionProfile.builder()
				.id(idBeingEdited)
				.name(nameField.getText().trim())
				.bootstrapServers(serversField.getText().replaceAll("\\s+", ""))
				.securityProtocol(protocol())
				.saslMechanism(mechanism())
				.username(blankToNull(usernameField.getText()))
				.oauthTokenEndpoint(blankToNull(tokenEndpointField.getText()))
				.oauthScope(blankToNull(scopeField.getText()))
				.showUncommitted(uncommittedBox.isSelected())
				.tlsCaFile(blankToNull(caField.getText()))
				.tlsCertificateFile(blankToNull(certificateField.getText()))
				.tlsAllowInvalidHostnames(invalidHostnamesBox.isSelected())
				// A user and password typed into the URL are dropped: they belong in the fields below.
				.registryUrl(registryUrl == null ? null : HttpSchemaRegistry.baseUrl(registryUrl))
				.registryAuth(registryAuth())
				.registryUsername(blankToNull(registryUsernameField.getText()))
				.build();
	}

	private static String typed(JPasswordField field) {
		String typed = new String(field.getPassword());
		return typed.isBlank() ? null : typed;
	}

	private String validateForm() {
		if (nameField.getText().isBlank()) {
			return tr("editor.error.name");
		}
		String servers = serversField.getText().replaceAll("\\s+", "");
		if (servers.isEmpty()) {
			return tr("editor.error.servers");
		}
		for (String server : servers.split(",")) {
			int colon = server.lastIndexOf(':');
			if (colon <= 0 || colon == server.length() - 1 || !server.substring(colon + 1).matches("\\d{1,5}")) {
				return tr("editor.error.servers");
			}
		}
		if (protocol().sasl()) {
			if (usernameField.getText().isBlank()) {
				return tr("editor.error.username");
			}
			if (mechanism() == SaslMechanism.OAUTHBEARER && !tokenEndpointField.getText().trim().matches("(?i)https?://.+")) {
				return tr("editor.error.token.endpoint");
			}
		}
		String registry = registryUrlField.getText().trim();
		if (!registry.isEmpty() && !registry.matches("(?i)https?://.+")) {
			return tr("editor.error.registry.url");
		}
		return null;
	}

	private void runTest() {
		String problem = validateForm();
		if (problem != null) {
			statusArea.setText(problem);
			return;
		}
		KafkaConnectionProfile profile = profileFromForm();
		var secrets = new ClientConfig.Secrets(typed(secretField), typed(certificatePasswordField),
				typed(registrySecretField));
		testButton.setEnabled(false);
		statusArea.setText(tr("editor.testing"));
		Thread.ofVirtual().name("kafka-test-connection").start(() -> {
			String text;
			try {
				text = tester.test(profile, secrets);
			} catch (Exception e) {
				text = tr("editor.test.failed", e.getMessage());
			}
			String shown = text;
			SwingUtilities.invokeLater(() -> {
				statusArea.setText(shown);
				statusArea.setCaretPosition(0);
				testButton.setEnabled(true);
			});
		});
	}

	private void onOk() {
		String problem = validateForm();
		if (problem != null) {
			statusArea.setText(problem);
			return;
		}
		KafkaConnectionProfile profile = profileFromForm();
		boolean takesSecret = profile.needsSecret();
		boolean certificate = profile.hasClientCertificate();
		boolean registry = profile.registryTakesSecret();
		result = new Result(profile,
				takesSecret ? typed(secretField) : null, takesSecret && rememberBox.isSelected(),
				certificate ? typed(certificatePasswordField) : null,
				certificate && rememberCertificatePasswordBox.isSelected(),
				registry ? typed(registrySecretField) : null, registry && rememberRegistryBox.isSelected());
		dispose();
	}

	private static String blankToNull(String text) {
		return text == null || text.isBlank() ? null : text.trim();
	}
}
