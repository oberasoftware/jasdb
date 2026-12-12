package com.oberasoftware.jasdb.acl;

import com.oberasoftware.jasdb.api.security.UserSession;
import com.oberasoftware.jasdb.api.model.User;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * @author Renze de Vries
 */
public class SecureUserSession implements UserSession {
    private final String sessionId;
    private final String encryptedContentKey;
    private final User user;
    private final byte[] accessTokenHash;

    public SecureUserSession(UserSession userSession) {
        this.sessionId = userSession.getSessionId();
        this.user = userSession.getUser();
        this.encryptedContentKey = userSession.getEncryptedContentKey();

        accessTokenHash = digest(userSession.getAccessToken());
    }

    private static byte[] digest(String token) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the Java runtime", e);
        }
    }

    public boolean matchesToken(String token) {
        return token != null && MessageDigest.isEqual(accessTokenHash, digest(token));
    }

    @Override
    public String getEncryptedContentKey() {
        return encryptedContentKey;
    }

    @Override
    public String getSessionId() {
        return sessionId;
    }

    @Override
    public String getAccessToken() {
        return HexFormat.of().formatHex(accessTokenHash);
    }

    @Override
    public User getUser() {
        return user;
    }
}
