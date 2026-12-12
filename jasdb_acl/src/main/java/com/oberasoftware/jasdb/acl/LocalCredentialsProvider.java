package com.oberasoftware.jasdb.acl;

import com.google.common.base.Function;
import com.google.common.collect.Lists;
import com.oberasoftware.jasdb.engine.metadata.Constants;
import com.oberasoftware.jasdb.core.SimpleEntity;
import com.oberasoftware.jasdb.api.security.AccessMode;
import com.oberasoftware.jasdb.api.security.CredentialsProvider;
import com.oberasoftware.jasdb.api.model.Grant;
import com.oberasoftware.jasdb.api.engine.MetadataStore;
import com.oberasoftware.jasdb.api.model.User;
import com.oberasoftware.jasdb.api.security.CryptoEngine;
import com.oberasoftware.jasdb.core.crypto.CryptoFactory;
import com.oberasoftware.jasdb.api.exceptions.JasDBSecurityException;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.List;

/**
 * @author Renze de Vries
 */
@Component
public class LocalCredentialsProvider implements CredentialsProvider {
    private static final Logger LOG = LoggerFactory.getLogger(LocalCredentialsProvider.class);

    private UserMetadataProvider userMetadataProvider;
    private GrantMetadataProvider grantMetadataProvider;

    @Autowired
    private MetadataStore metadataStore;

    @PostConstruct
    public void initialize() throws JasDBStorageException {
        userMetadataProvider = metadataStore.getMetadataProvider(UserMetadataProvider.USERMETA_TYPE);
        grantMetadataProvider = metadataStore.getMetadataProvider(GrantMetadataProvider.GRANT_TYPE);

        //Checks if there is at least a basic user present, if not creates one
        if(userMetadataProvider.getUsers().isEmpty()) {
            createMandatoryAdminUser();
        }
    }

    private void createMandatoryAdminUser() throws JasDBStorageException {
        CryptoEngine cryptoEngine = CryptoFactory.getEngine();
        String salt = cryptoEngine.generateSalt();
        String contentKey = cryptoEngine.generateSalt();
        String passwordFile = System.getProperty("jasdb.bootstrap-password-file", System.getenv("JASDB_BOOTSTRAP_PASSWORD_FILE"));
        if (passwordFile == null || passwordFile.isBlank()) {
            throw new JasDBSecurityException("A bootstrap password file is required for a new secured database");
        }
        String password;
        try (var reader = Files.newBufferedReader(Path.of(passwordFile))) {
            password = reader.readLine();
        } catch (IOException e) {
            throw new JasDBSecurityException("Unable to read bootstrap password file", e);
        }
        if (password == null || password.isBlank()) {
            throw new JasDBSecurityException("Bootstrap password is empty");
        }
        String encryptedContentKey = cryptoEngine.encrypt(salt, password, contentKey);

        User user = new UserMeta("admin", "localhost", encryptedContentKey, salt, cryptoEngine.hash(salt, password), cryptoEngine.getDescriptor());

        Grant grant = new GrantMeta("admin", AccessMode.ADMIN);
        GrantObjectMeta grantsMeta = new GrantObjectMeta(Constants.OBJECT_SEPARATOR, grant);
        String unencryptedGrants = SimpleEntity.toJson(GrantObjectMeta.toEntity(grantsMeta));

        String encryptedGrants = cryptoEngine.encrypt(salt, contentKey, unencryptedGrants);
        EncryptedGrants grants = new EncryptedGrants(grantsMeta.getObjectName(), encryptedGrants, salt, cryptoEngine.getDescriptor());
        // Writing the user last allows an interrupted first startup to retry the bootstrap.
        grantMetadataProvider.persistGrant(grants);
        userMetadataProvider.addUser(user);
    }

    @Override
    public User getUser(String userName, String sourceHost, String password) throws JasDBStorageException {
        User user = userMetadataProvider.getUser(userName);
        CryptoEngine cryptoEngine = CryptoFactory.getEngine(user.getEncryptionEngine());
        String providedHash = cryptoEngine.hash(user.getPasswordSalt(), password);
        boolean matches = MessageDigest.isEqual(user.getPasswordHash().getBytes(StandardCharsets.UTF_8), providedHash.getBytes(StandardCharsets.UTF_8));
        if (matches && hostMatches(user.getHost(), sourceHost)) {
            LOG.debug("Authenticated user={}", userName);
            return user;
        } else {
            throw new JasDBSecurityException("Could not authenticate, invalid credentials");
        }
    }

    private boolean hostMatches(String allowed, String actual) {
        if (allowed.equals("*") || allowed.equals(actual)) {
            return true;
        }
        return allowed.equals("localhost") && ("127.0.0.1".equals(actual) || "::1".equals(actual) || "0:0:0:0:0:0:0:1".equals(actual));
    }

    @Override
    public void deleteUser(String userName) throws JasDBStorageException {
        userMetadataProvider.delUser(userName);
    }

    @Override
    public List<String> getUsers() throws JasDBStorageException {
        return Lists.transform(userMetadataProvider.getUsers(), new Function<User, String>() {
            @Override
            public String apply(User user) {
                return user.getUsername();
            }
        });
    }

    @Override
    public User addUser(String userName, String allowedHost, String contentKey, String password) throws JasDBStorageException {
        if(!userMetadataProvider.hasUser(userName)) {
            CryptoEngine cryptoEngine = CryptoFactory.getEngine();
            String salt = cryptoEngine.generateSalt();
            String encryptedContentKey = cryptoEngine.encrypt(salt, password, contentKey);
            String passwordHash = cryptoEngine.hash(salt, password);

            User user = new UserMeta(userName, allowedHost, encryptedContentKey, salt, passwordHash, cryptoEngine.getDescriptor());
            userMetadataProvider.addUser(user);
            return user;
        } else {
            return userMetadataProvider.getUser(userName);
        }
    }
}
