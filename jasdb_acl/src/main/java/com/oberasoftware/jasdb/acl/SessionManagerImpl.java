package com.oberasoftware.jasdb.acl;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.oberasoftware.jasdb.api.security.AccessMode;
import com.oberasoftware.jasdb.api.security.SessionManager;
import com.oberasoftware.jasdb.api.security.UserManager;
import com.oberasoftware.jasdb.api.security.UserSession;
import com.oberasoftware.jasdb.api.security.Credentials;
import com.oberasoftware.jasdb.api.model.User;
import com.oberasoftware.jasdb.api.security.CryptoEngine;
import com.oberasoftware.jasdb.core.crypto.CryptoFactory;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.core.security.UserSessionImpl;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * @author Renze de Vries
 */
@Component
public class SessionManagerImpl implements SessionManager {
    public static final Duration SESSION_LIFETIME = Duration.ofHours(1);

    private final Cache<String, SecureUserSession> sessions = CacheBuilder.newBuilder()
            .expireAfterWrite(SESSION_LIFETIME)
            .build();

    @Autowired
    private UserManager userManager;


    @Override
    public UserSession startSession(Credentials credentials) throws JasDBStorageException {
        User user = userManager.authenticate(credentials);

        String sessionId = UUID.randomUUID().toString();
        String token = UUID.randomUUID().toString();

        CryptoEngine userEncryptionEngine = CryptoFactory.getEngine(user.getEncryptionEngine());
        String encryptedContentKey = user.getEncryptedContentKey();
        String contentKey = userEncryptionEngine.decrypt(user.getPasswordSalt(), credentials.getPassword(), encryptedContentKey);
        encryptedContentKey = userEncryptionEngine.encrypt(user.getPasswordSalt(), token, contentKey);

        UserSession session = new UserSessionImpl(sessionId, token, encryptedContentKey, user);
        userManager.authorize(session, "/", AccessMode.CONNECT);

        sessions.put(sessionId, new SecureUserSession(session));

        return session;
    }

    @Override
    public boolean sessionValid(String sessionId) throws JasDBStorageException {
        return sessions.getIfPresent(sessionId) != null;
    }

    @Override
    public List<UserSession> getActiveSessions() throws JasDBStorageException {
        return new ArrayList<UserSession>(sessions.asMap().values());
    }

    @Override
    public void endSession(String sessionId) throws JasDBStorageException {
        sessions.invalidate(sessionId);
    }

    @Override
    public UserSession getSession(String sessionId) throws JasDBStorageException {
        return sessions.getIfPresent(sessionId);
    }
}
