/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * All rights reserved.
 *
 * Licensed under the 2-Clause BSD License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://opensource.org/license/bsd-2-clause
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.postgresql.cms;

import org.postgresql.core.ORQueryExecutor;
import org.postgresql.log.Log;
import org.postgresql.log.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Idle-connection drainer for unsolicited CMS notify packets on {@code jdbc:oGRAC://}.
 * Query execution already consumes CMS packets on the same stream; this monitor covers the
 * idle case so the client does not wait for the next SQL to learn that a node went down.
 *
 * <p>Registered connections are partitioned into a fixed number of shards, each drained by its
 * own background thread, so the per-connection check cost and notification latency scale with
 * {@code SHARD_COUNT} instead of the total connection count.</p>
 *
 * @author zhangting
 * @since  2026-11-16
 */
public final class ORCmsPushMonitor {
    private static final Log LOGGER = Logger.getLogger(ORCmsPushMonitor.class.getName());
    private static final long POLL_INTERVAL_MS = 200L;

    /**
     * Number of polling shards. Bounded to avoid spawning excessive threads on hosts with many
     * processors, while still spreading the drain work across available cores.
     */
    private static final int SHARD_COUNT =
            Math.min(Math.max(Runtime.getRuntime().availableProcessors(), 1), 64);

    private static final List<CopyOnWriteArrayList<ORQueryExecutor>> SHARDS =
            new ArrayList<CopyOnWriteArrayList<ORQueryExecutor>>(SHARD_COUNT);
    private static final AtomicBoolean[] STARTED = new AtomicBoolean[SHARD_COUNT];

    static {
        for (int i = 0; i < SHARD_COUNT; i++) {
            SHARDS.add(new CopyOnWriteArrayList<ORQueryExecutor>());
            STARTED[i] = new AtomicBoolean(false);
        }
    }

    private ORCmsPushMonitor() {
    }

    /**
     * start draining CMS packets for an oGRAC connection
     *
     * @param executor query executor
     */
    public static void register(ORQueryExecutor executor) {
        if (executor == null) {
            return;
        }
        int shard = shardIndex(executor);
        SHARDS.get(shard).addIfAbsent(executor);
        startShardIfNeeded(shard);
    }

    /**
     * stop draining CMS packets for an oGRAC connection
     *
     * @param executor query executor
     */
    public static void unregister(ORQueryExecutor executor) {
        if (executor != null) {
            SHARDS.get(shardIndex(executor)).remove(executor);
        }
    }

    private static int shardIndex(ORQueryExecutor executor) {
        return Math.floorMod(executor.hashCode(), SHARD_COUNT);
    }

    private static void startShardIfNeeded(int shard) {
        if (!STARTED[shard].compareAndSet(false, true)) {
            return;
        }
        Thread thread = new Thread(new DrainTask(shard), "ograc-cms-push-monitor-" + shard);
        thread.setDaemon(true);
        thread.setUncaughtExceptionHandler(new Thread.UncaughtExceptionHandler() {
            @Override
            public void uncaughtException(Thread t, Throwable e) {
                LOGGER.warn("uncaught exception in CMS push monitor thread " + t.getName() + ": " + e);
            }
        });
        thread.start();
    }

    /**
     * poll a single shard of registered executors for idle CMS packets
     */
    private static final class DrainTask implements Runnable {
        private final int shard;

        DrainTask(int shard) {
            this.shard = shard;
        }

        @Override
        public void run() {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    sleepQuietly();
                    try {
                        drainShard();
                    } catch (IllegalStateException | IllegalArgumentException | IndexOutOfBoundsException e) {
                        LOGGER.warn("CMS push monitor drain failed: " + e.getMessage());
                    }
                }
            } finally {
                STARTED[shard].set(false);
            }
        }

        private void sleepQuietly() {
            try {
                Thread.sleep(POLL_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void drainShard() {
            CopyOnWriteArrayList<ORQueryExecutor> executors = SHARDS.get(shard);
            List<ORQueryExecutor> closed = new ArrayList<ORQueryExecutor>();
            for (ORQueryExecutor executor : executors) {
                if (executor.isClosed()) {
                    closed.add(executor);
                    continue;
                }
                drainOne(executor);
            }
            if (!closed.isEmpty()) {
                executors.removeAll(closed);
            }
        }

        private void drainOne(ORQueryExecutor executor) {
            try {
                executor.drainCmsNotifications();
            } catch (IllegalStateException | IllegalArgumentException | IndexOutOfBoundsException e) {
                LOGGER.warn("CMS idle drain failed: " + e.getMessage());
            }
        }
    }
}