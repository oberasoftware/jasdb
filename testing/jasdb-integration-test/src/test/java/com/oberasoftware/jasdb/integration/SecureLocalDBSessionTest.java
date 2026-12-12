package com.oberasoftware.jasdb.integration;


import com.oberasoftware.jasdb.test.DBSessionTest;
import java.nio.file.Files;

/**
 * @author Renze de Vries
 */
public class SecureLocalDBSessionTest extends DBSessionTest {
    public SecureLocalDBSessionTest() {
        super(new OverrideSecureSessionFactory());
    }

    @Override
    public void tearDown() throws Exception {
        System.clearProperty("jasdb-config");
        System.clearProperty("jasdb.bootstrap-password-file");
        super.tearDown();
    }

    @Override
    public void setUp() throws Exception {
        var secret = temporaryFolder.newFile().toPath();
        Files.writeString(secret, OverrideSecureSessionFactory.PASSWORD);
        System.setProperty("jasdb.bootstrap-password-file", secret.toString());
        System.setProperty("jasdb-config", "jasdb-local-withsecurity.xml");
        super.setUp();
    }
}
