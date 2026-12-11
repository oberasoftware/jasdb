package com.oberasoftware.jasdb.core.concurrency;

import com.oberasoftware.jasdb.api.exceptions.LockingException;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * @author Renze de Vries
 */
public class ResourceLockManagerTest {
    @Test(expected = TimeoutException.class)
    public void testExclusiveLockNotWithSharedLock() throws TimeoutException, InterruptedException, ExecutionException {
        final ResourceLockManager lockManager = new ResourceLockManager();
        lockManager.sharedLock();

        ExecutorService executorService = Executors.newFixedThreadPool(1);
        Future<Void> exclLock = executorService.submit(new Callable<Void>() {
            @Override
            public Void call() throws Exception {
                lockManager.exclusiveLock();
                return null;
            }
        });
        try {
            exclLock.get(100, TimeUnit.MILLISECONDS);
        } finally {
            lockManager.exclusiveUnlock();
            executorService.shutdown();
        }
    }

    @Test
    public void testExclusiveLockCombinedWithSharedLock() throws TimeoutException, InterruptedException, ExecutionException {
        final ResourceLockManager lockManager = new ResourceLockManager();
        ExecutorService executorService = Executors.newFixedThreadPool(1);
        Future<Void> sharedLock = executorService.submit(new Callable<Void>() {
            @Override
            public Void call() throws Exception {
                lockManager.exclusiveLock();
                lockManager.sharedLock();
                return null;
            }
        });
        sharedLock.get(1000, TimeUnit.MILLISECONDS);

        assertTrue(lockManager.isResourceValid());
        assertEquals(1, lockManager.getSharedLocks());
        lockManager.sharedUnlock();
        lockManager.exclusiveUnlock();
        assertEquals(0, lockManager.getSharedLocks());
    }

    @Test
    public void testSharedLock() throws TimeoutException, InterruptedException, ExecutionException {
        final ResourceLockManager lockManager = new ResourceLockManager();
        try {
            lockManager.sharedLock();
            lockManager.sharedLock();
            lockManager.sharedLock();
        } finally {
            lockManager.sharedUnlock();
            lockManager.sharedUnlock();
            lockManager.sharedUnlock();
        }
    }

    @Test
    public void testSharedLockCloseResource() throws TimeoutException, InterruptedException, ExecutionException {
        final ResourceLockManager lockManager = new ResourceLockManager();
        lockManager.sharedLock();
        assertTrue(lockManager.isResourceValid());

        ExecutorService executorService = Executors.newFixedThreadPool(1);
        Future<Void> closeResource = executorService.submit(new Callable<Void>() {
            @Override
            public Void call() throws Exception {
                lockManager.exclusiveLock();
                lockManager.exclusiveUnlock(true);

                try {
                    lockManager.exclusiveLock();
                    Assert.assertFalse("We expect a lock expection as resource is invalid", true);
                } catch(LockingException e) {
                    //we expect this
                }

                try {
                    lockManager.sharedLock();
                    Assert.assertFalse("We expect a lock expection as resource is invalid", true);
                } catch(LockingException e) {
                    //we expect this
                }
                return null;
            }
        });
        try {
            closeResource.get(100, TimeUnit.MILLISECONDS);
            executorService.shutdown();
            Assert.assertFalse("Close resource should block on shared lock", true);
        } catch(TimeoutException e) {
            //we expect this
        }

        lockManager.sharedUnlock();

        //now it should complete
        try {
            closeResource.get(1000, TimeUnit.MILLISECONDS);
        } finally {
            executorService.shutdown();
        }
        Assert.assertFalse(lockManager.isResourceValid());
    }

    @Test
    public void sharedLockAfterExclusiveUnlockStillBlocksAnotherExclusiveOwner() throws Exception {
        ResourceLockManager lockManager = new ResourceLockManager();
        lockManager.exclusiveLock();
        lockManager.exclusiveUnlock(false);
        lockManager.sharedLock();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<Void> concurrentExclusive = executorService.submit(() -> {
            lockManager.exclusiveLock();
            lockManager.exclusiveUnlock(false);
            return null;
        });
        try {
            assertThrows(TimeoutException.class, () -> concurrentExclusive.get(100, TimeUnit.MILLISECONDS));
        } finally {
            lockManager.sharedUnlock();
            executorService.shutdownNow();
        }
    }

    @Test
    public void exclusiveWaiterIsRejectedAfterResourceIsInvalidated() throws Exception {
        ResourceLockManager lockManager = new ResourceLockManager();
        lockManager.sharedLock();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch invalidatorStarted = new CountDownLatch(1);
        Future<Void> invalidator = executor.submit(() -> {
            invalidatorStarted.countDown();
            lockManager.exclusiveLock();
            lockManager.exclusiveUnlock(true);
            return null;
        });
        invalidatorStarted.await(1, TimeUnit.SECONDS);
        Future<Void> waiter = executor.submit(() -> {
            lockManager.exclusiveLock();
            return null;
        });
        lockManager.sharedUnlock();
        invalidator.get(1, TimeUnit.SECONDS);
        ExecutionException failure = assertThrows(ExecutionException.class, () -> waiter.get(1, TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof LockingException);
        executor.shutdownNow();
    }

    @Test
    public void interruptedExclusiveWaitPreservesInterruptStatus() throws Exception {
        ResourceLockManager lockManager = new ResourceLockManager();
        lockManager.sharedLock();
        AtomicBoolean interruptPreserved = new AtomicBoolean();
        CountDownLatch waiting = new CountDownLatch(1);
        Thread thread = new Thread(() -> {
            waiting.countDown();
            try {
                lockManager.exclusiveLock();
            } catch(LockingException e) {
                interruptPreserved.set(Thread.currentThread().isInterrupted());
            }
        });
        thread.start();
        waiting.await(1, TimeUnit.SECONDS);
        thread.interrupt();
        thread.join(1000);
        lockManager.sharedUnlock();
        assertTrue(interruptPreserved.get());
    }

    @Test
    public void exclusiveOwnerCanUnlockWhileSharedWaiterIsBlocked() throws Exception {
        ResourceLockManager lockManager = new ResourceLockManager();
        lockManager.exclusiveLock();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<Void> waiter = executor.submit(() -> {
            lockManager.sharedLock();
            lockManager.sharedUnlock();
            return null;
        });
        Thread.sleep(25);
        lockManager.exclusiveUnlock(false);
        waiter.get(1, TimeUnit.SECONDS);
        executor.shutdownNow();
    }
}
