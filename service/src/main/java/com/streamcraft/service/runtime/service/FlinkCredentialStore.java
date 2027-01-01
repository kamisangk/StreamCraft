package com.streamcraft.service.runtime.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.shared.flink.FlinkTls;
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
    private final ObjectMapper mapper = new ObjectMapper();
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
        return seal(headerMetadata(target), encode(headers));
    }

    public String encryptModelKey(String baseUrl, long revision, String value) {
        return seal("assistant-key\n" + revision + "\n" + baseUrl, value);
    }

    public String decryptModelKey(String baseUrl, long revision, String encrypted) {
        return open("assistant-key\n" + revision + "\n" + baseUrl, encrypted);
    }

    public String encryptPipelineRevision(long pipelineId, long revision, String definition) {
        return seal(revisionMetadata(pipelineId, revision), definition);
    }

    public String decryptPipelineRevision(long pipelineId, long revision, String encrypted) {
        return open(revisionMetadata(pipelineId, revision), encrypted);
    }

    private String revisionMetadata(long pipelineId, long revision) {
        return "pipeline-revision\n" + pipelineId + "\n" + revision;
    }

    String encryptSecret(FlinkRuntimeTarget target, String secret) {
        return seal(oauthMetadata(target), secret);
    }

    String decryptSecret(FlinkRuntimeTarget target) {
        return open(oauthMetadata(target), target.getEncryptedHeaders());
    }

    String encryptTls(FlinkRuntimeTarget target, FlinkTls tls) {
        try {
            return seal(tlsMetadata(target), mapper.writeValueAsString(tls));
        } catch (IOException e) {
            throw new IllegalArgumentException(messages.get("runtimeTarget.error.key"));
        }
    }

    FlinkTls decryptTls(FlinkRuntimeTarget target) {
        if (!target.isCustomCa() && !target.isMtls()) return FlinkTls.none();
        try {
            String json = open(tlsMetadata(target), target.getEncryptedTls());
            return mapper.readValue(json, FlinkTls.class);
        } catch (IOException e) {
            throw new IllegalArgumentException(messages.get("runtimeTarget.error.decrypt"));
        }
    }

    private String seal(String metadata, String value) {
        byte[] iv = new byte[IV_BYTES];
        random.nextBytes(iv);
        try {
            Cipher cipher = cipher(Cipher.ENCRYPT_MODE, metadata, iv);
            byte[] encrypted = cipher.doFinal(value.getBytes(StandardCharsets.UTF_8));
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
        String decoded = open(headerMetadata(target), stored);
        Map<String, String> headers = new LinkedHashMap<>();
        for (String line : decoded.split("\n")) {
            int separator = line.indexOf(':');
            headers.put(line.substring(0, separator), line.substring(separator + 1));
        }
        return headers;
    }

    private String open(String metadata, String stored) {
        try {
            if (stored == null || !stored.startsWith("v1:")) throw new IllegalArgumentException();
            byte[] data = Base64.getDecoder().decode(stored.substring(3));
            if (data.length < IV_BYTES + 16) throw new IllegalArgumentException();
            Cipher cipher = cipher(Cipher.DECRYPT_MODE, metadata, Arrays.copyOf(data, IV_BYTES));
            byte[] decoded = cipher.doFinal(data, IV_BYTES, data.length - IV_BYTES);
            return new String(decoded, StandardCharsets.UTF_8);
        } catch (IOException | GeneralSecurityException | IllegalArgumentException e) {
            throw new IllegalArgumentException(messages.get("runtimeTarget.error.decrypt"));
        }
    }

    // Flink ClientUtils reads one name:value pair per line and splits at the first colon.
    public static String encode(Map<String, String> headers) {
        return headers.entrySet().stream().map(entry -> entry.getKey() + ":" + entry.getValue())
                .collect(Collectors.joining("\n"));
    }

    private String headerMetadata(FlinkRuntimeTarget target) {
        return String.join("\n", target.getJobManagerUrl(), target.getAuthType().name(),
                target.getAuthUsername(), target.getHeaderNames());
    }

    private String oauthMetadata(FlinkRuntimeTarget target) {
        return String.join("\n", "oauth2", target.getJobManagerUrl(), target.getTokenUrl(),
                target.getClientId(), target.getOauthScope());
    }

    private String tlsMetadata(FlinkRuntimeTarget target) {
        return "tls\n" + target.getJobManagerUrl() + "\n" + target.isCustomCa() + "\n" + target.isMtls();
    }

    private Cipher cipher(int mode, String metadata, byte[] iv) throws GeneralSecurityException, IOException {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(mode, key(mode == Cipher.ENCRYPT_MODE), new GCMParameterSpec(128, iv));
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
