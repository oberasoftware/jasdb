package com.oberasoftware.jasdb.service;

import com.oberasoftware.jasdb.api.session.Entity;
import com.oberasoftware.jasdb.api.session.EntityBag;
import com.oberasoftware.jasdb.core.SimpleEntity;
import com.oberasoftware.jasdb.engine.HomeLocatorUtil;
import com.oberasoftware.jasdb.service.local.LocalDBSession;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

public class CleanShutdownRestartTest {
    private static final String BAG_NAME = "restartBag";
    private static final long EMPTY_WAL_LENGTH = Integer.BYTES * 2L;

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private File home;

    @Before
    public void setUp() throws Exception {
        home = temporaryFolder.newFolder();
        System.setProperty(HomeLocatorUtil.JASDB_HOME, home.toString());
    }

    @After
    public void tearDown() {
        if(JasDBMain.isStarted()) {
            JasDBMain.shutdown();
        }
    }

    @Test
    public void normalShutdownCheckpointsCoordinatorBeforeRestart() throws Exception {
        EntityBag bag = new LocalDBSession().createOrGetBag(BAG_NAME);
        Entity stored = bag.addEntity(new SimpleEntity().addProperty("name", "durable"));

        JasDBMain.shutdown();

        File coordinatorWal = new File(new File(home, ".jasdb"), BAG_NAME + ".pjs.engine.wal");
        assertEquals(EMPTY_WAL_LENGTH, coordinatorWal.length());

        EntityBag reopenedBag = new LocalDBSession().getBag(BAG_NAME);
        assertNotNull(reopenedBag);
        assertEquals(1, reopenedBag.getSize());
        assertEquals("durable", reopenedBag.getEntity(stored.getInternalId())
                .getProperty("name").getFirstValueObject());
    }
}
