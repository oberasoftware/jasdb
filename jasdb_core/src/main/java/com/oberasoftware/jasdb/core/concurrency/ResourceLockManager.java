package com.oberasoftware.jasdb.core.concurrency;

import com.oberasoftware.jasdb.api.exceptions.LockingException;

import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;

/**
 * This resource lock manager allows handing out shared locks and exclusive locks, it however
 * can also stop handing out new shared locks when the resource gets invalidated.
 *
 * @author Renze de Vries
 */
public class ResourceLockManager {
    private int sharedLocks;
    private boolean semaphoreHeldByReaders;

    private final ReentrantLock sharedResourceLock;
    private final Semaphore exclusiveResourceLock;
    private volatile boolean resourceValid = true;

    private long ownerThreadId = -1;

    public ResourceLockManager() {
        sharedResourceLock = new ReentrantLock();
        exclusiveResourceLock = new Semaphore(1, true);
    }

    public void exclusiveLock() {
        if(!resourceValid) {
            throw new LockingException("Resource is no longer valid, lock not allowed");
        }
        try {
            exclusiveResourceLock.acquire();
            if(!resourceValid) {
                exclusiveResourceLock.release();
                throw new LockingException("Resource is no longer valid, lock not allowed");
            }
            ownerThreadId = Thread.currentThread().getId();
        } catch(InterruptedException e) {
            Thread.currentThread().interrupt();
            LockingException failure = new LockingException("Interrupted while waiting for exclusive resource lock");
            failure.initCause(e);
            throw failure;
        }
    }

    public int getSharedLocks() {
        return sharedLocks;
    }

    public void exclusiveUnlock() {
        exclusiveUnlock(false);
    }

    public void exclusiveUnlock(boolean invalidate) {
        sharedResourceLock.lock();
        try {
            if(invalidate) {
                resourceValid = false;
            }
            ownerThreadId = -1;
            if(sharedLocks > 0) {
                semaphoreHeldByReaders = true;
            } else {
                exclusiveResourceLock.release();
            }
        } finally {
            sharedResourceLock.unlock();
        }
    }

    public void sharedLock() {
        boolean semaphoreAcquired = false;
        try {
            sharedResourceLock.lockInterruptibly();
            try {
                if(!resourceValid) {
                    throw new LockingException("Resource is no longer valid, lock not allowed");
                }
                if((sharedLocks > 0 && semaphoreHeldByReaders)
                        || Thread.currentThread().getId() == ownerThreadId) {
                    sharedLocks++;
                    return;
                }
            } finally {
                sharedResourceLock.unlock();
            }

            exclusiveResourceLock.acquire();
            semaphoreAcquired = true;
            sharedResourceLock.lockInterruptibly();
            try {
                if(resourceValid) {
                    semaphoreHeldByReaders = true;
                    sharedLocks++;
                    semaphoreAcquired = false;
                } else {
                    throw new LockingException("Resource is no longer valid, lock not allowed");
                }
            } finally {
                sharedResourceLock.unlock();
            }
        } catch(InterruptedException e) {
            Thread.currentThread().interrupt();
            LockingException failure = new LockingException("Interrupted while waiting for shared resource lock");
            failure.initCause(e);
            throw failure;
        } finally {
            if(semaphoreAcquired) {
                exclusiveResourceLock.release();
            }
        }
    }

    public void sharedUnlock() {
        sharedResourceLock.lock();
        try {
            if(sharedLocks <= 0) {
                throw new IllegalStateException("Shared resource lock is not held");
            }
            sharedLocks--;
            if(sharedLocks == 0 && semaphoreHeldByReaders) {
                semaphoreHeldByReaders = false;
                exclusiveResourceLock.release();
            }
        } finally {
            sharedResourceLock.unlock();
        }
    }

    public boolean isResourceValid() {
        return resourceValid;
    }
}
