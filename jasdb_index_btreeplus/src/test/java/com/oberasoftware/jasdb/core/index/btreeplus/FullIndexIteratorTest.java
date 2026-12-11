package com.oberasoftware.jasdb.core.index.btreeplus;

import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.exceptions.RuntimeJasDBException;
import com.oberasoftware.jasdb.core.index.btreeplus.locking.LockIntentType;
import com.oberasoftware.jasdb.core.index.btreeplus.locking.LockManager;
import com.oberasoftware.jasdb.api.concurrency.ReadWriteLock;
import org.junit.Test;

import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class FullIndexIteratorTest {
    @Test
    public void traversalFailureIsPropagatedAndLockChainIsReleased() throws Exception {
        RootBlock root = mock(RootBlock.class);
        LockManager lockManager = mock(LockManager.class);
        BlockPersister persister = mock(BlockPersister.class);
        when(root.getLockManager()).thenReturn(mock(ReadWriteLock.class));
        doThrow(new JasDBStorageException("injected page read failure"))
                .when(root).findFirstLeaveBlock(LockIntentType.READ);
        FullIndexIterator iterator = new FullIndexIterator(root, lockManager, persister);

        assertThrows(RuntimeJasDBException.class, iterator::hasNext);
        verify(lockManager).releaseLockChain();
    }
}
