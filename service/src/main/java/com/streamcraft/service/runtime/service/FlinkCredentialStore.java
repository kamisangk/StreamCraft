package com.streamcraft.service.runtime.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class FlinkCredentialStore {
    private static final int IV_BYTES = 12;
    private final SecureRandom random = new SecureRandom();
    private final String configuredKey;
    private final Path keyFile;
    private final UiMessageService messages;
    private SecretKey key;

    @Autowired
    public FlinkCredentialStore(@Value("${STREAMCRAFT_FLINK_CREDENTIAL_KEY:}") String configuredKey,
            UiMessageService messages) {
        this(configuredKey, Path.of(System.getProperty("user.home"), ".streamcraft", "flink-credentials.key"), messages);
    }

    public FlinkCredentialStore(String configuredKey, Path keyFile, UiMessageService messages) {
        this.configuredKey = configuredKey;
        this.keyFile = keyFile;
        this.messages = messages;
    }

    public String encrypt(FlinkRuntimeTarget target, Map<String, String> headers) {
        byte[] iv = new byte[IV_BYTES];
        random.nextBytes(iv);
        try {
            Cipher cipher = cipher(Cipher.ENCRYPT_MODE, target, iv);
            byte[] encrypted = cipher.doFinal(encode(headers).getBytes(StandardCharsets.UTF_8));
            byte[] data = ByteBuffer.allocate(iv.length + encrypted.length).put(iv).put(encrypted).array();
            return "v1:" + Base64.getEncoder().encodeToString(data);
        } catch (IOException | GeneralSecurityException | IllegalArgumentException e) {
            throw new IllegalArgumentException(messages.get("runtimeTarget.error.key"));
        }
    }

    public Map<String, String> decrypt(FlinkRuntimeTarget target) {
        String stored = target.getEncryptedHeaders();
        if (stored == null && target.getAuthType() == FlinkAuthType.NONE) {
            return Map.of();
        }
        try {
            if (stored == null || !stored.startsWith("v1:")) throw new IllegalArgumentException();
            byte[] data = Base64.getDecoder().decode(stored.substring(3));
            if (data.length < IV_BYTES + 16) throw new IllegalArgumentException();
            Cipher cipher = cipher(Cipher.DECRYPT_MODE, target, Arrays.copyOf(data, IV_BYTES));
            byte[] decoded = cipher.doFinal(data, IV_BYTES, data.length - IV_BYTES);
            Map<String, String> headers = new LinkedHashMap<>();
            for (String line : new String(decoded, StandardCharsets.UTF_8).split("\n")) {
                int separator = line.indexOf(':');
                headers.put(line.substring(0, separator), line.substring(separator + 1));
            }
            return headers;
        } catch (IOException | GeneralSecurityException | IllegalArgumentException e) {
            throw new IllegalArgumentException(messages.get("runtimeTarget.error.decrypt"));
        }
    }

    // Flink ClientUtils reads one name:value pair per line and splits at the first colon.
    public static String encode(Map<String, String> headers) {
        return headers.entrySet().stream().map(entry -> entry.getKey() + ":" + entry.getValue())
                .collect(Collectors.joining("\n"));
    }

    private Cipher cipher(int mode, FlinkRuntimeTarget target, byte[] iv) throws GeneralSecurityException, IOException {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(mode, key(mode == Cipher.ENCRYPT_MODE), new GCMParameterSpec(128, iv));
        String metadata = String.join("\n", target.getJobManagerUrl(), target.getAuthType().name(),
                target.getAuthUsername(), target.getHeaderNames());
        cipher.updateAAD(metadata.getBytes(StandardCharsets.UTF_8));
        return cipher;
    }

    private synchronized SecretKey key(boolean create) throws IOException {
        if (key == null) {
            if (configuredKey.isBlank() && create && Files.notExists(keyFile)) {
                Files.createDirectories(keyFile.getParent());
                Path temp = Files.createTempFile(keyFile.getParent(), "flink-", ".tmp");
                try {
                    byte[] bytes = new byte[32];
                    random.nextBytes(bytes);
                    Files.writeString(temp, Base64.getEncoder().encodeToString(bytes));
                    Files.move(temp, keyFile);
                } catch (FileAlreadyExistsException concurrentCreation) {
                    // Another service instance published its key first.
                } finally {
                    Files.deleteIfExists(temp);
                }
            }
            String encoded = configuredKey.isBlank() ? Files.readString(keyFile) : configuredKey;
            byte[] bytes = Base64.getDecoder().decode(encoded.trim());
            if (bytes.length != 32) throw new IllegalArgumentException();
            key = new SecretKeySpec(bytes, "AES");
        }
        return key;
    }
}
