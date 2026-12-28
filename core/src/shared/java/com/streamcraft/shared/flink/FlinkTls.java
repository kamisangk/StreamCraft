package com.streamcraft.shared.flink;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateFactory;
import java.security.cert.CertificateNotYetValidException;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.Collections;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

/** Base64-encoded TLS files for one Flink connection. */
public record FlinkTls(String trustStore, String trustStorePassword, String keyStore, String keyStorePassword) {
    public static FlinkTls none() {
        return new FlinkTls(null, null, null, null);
    }

    public boolean enabled() {
        return present(trustStore) || present(keyStore);
    }

    @Override
    public String toString() {
        return "FlinkTls[enabled=" + enabled() + "]";
    }

    public SSLContext sslContext() {
        try {
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(keyManagers(), trustManagers(), null);
            return context;
        } catch (GeneralSecurityException | IOException | RuntimeException e) {
            // Provider and decoding errors may quote the supplied data.
            throw new IllegalArgumentException("Invalid Flink TLS certificate, key store or password.");
        }
    }

    private TrustManager[] trustManagers() throws GeneralSecurityException, IOException {
        if (!present(trustStore)) return null;
        byte[] bytes = Base64.getDecoder().decode(trustStore);
        KeyStore anchors;
        try {
            CertificateFactory certificates = CertificateFactory.getInstance("X.509");
            var chain = certificates.generateCertificates(new ByteArrayInputStream(bytes));
            anchors = KeyStore.getInstance("PKCS12");
            anchors.load(null, null);
            for (Certificate certificate : chain) {
                anchors.setCertificateEntry("cert-" + anchors.size(), certificate);
            }
        } catch (CertificateException e) {
            anchors = loadStore(bytes, password(trustStorePassword));
        }
        TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(anchors);
        TrustManager[] managers = factory.getTrustManagers();
        for (TrustManager manager : managers) {
            if (manager instanceof X509TrustManager x509 && x509.getAcceptedIssuers().length > 0) {
                return managers;
            }
        }
        throw new CertificateException();
    }

    private KeyManager[] keyManagers() throws GeneralSecurityException, IOException {
        if (!present(keyStore)) return null;
        char[] password = password(keyStorePassword);
        KeyStore keys = loadStore(Base64.getDecoder().decode(keyStore), password);
        for (String alias : Collections.list(keys.aliases())) {
            if (!(keys.getCertificate(alias) instanceof X509Certificate certificate)
                    || !(keys.getKey(alias, password) instanceof PrivateKey key)
                    || !key.getAlgorithm().equalsIgnoreCase(certificate.getPublicKey().getAlgorithm())) {
                keys.deleteEntry(alias);
                continue;
            }
            try {
                certificate.checkValidity();
            } catch (CertificateExpiredException | CertificateNotYetValidException invalid) {
                keys.deleteEntry(alias);
            }
        }
        if (keys.size() == 0) throw new GeneralSecurityException();
        KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(keys, password);
        return factory.getKeyManagers();
    }

    private static KeyStore loadStore(byte[] bytes, char[] password) throws GeneralSecurityException, IOException {
        boolean jks = bytes.length >= 4 && ByteBuffer.wrap(bytes).getInt() == 0xfeedfeed;
        KeyStore store = KeyStore.getInstance(jks ? "JKS" : "PKCS12");
        store.load(new ByteArrayInputStream(bytes), password);
        return store;
    }

    private static boolean present(String value) {
        return value != null && !value.isBlank();
    }

    private static char[] password(String value) {
        return value == null ? new char[0] : value.toCharArray();
    }
}
