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

import org.postgresql.PGProperty;
import org.postgresql.log.Log;
import org.postgresql.log.Logger;
import org.postgresql.util.HostSpec;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Process-wide cache of CMS-pushed cluster status for {@code jdbc:oGRAC://} connections.
 * Status is applied immediately when CMS notifies the client, without waiting for a probe.
 *
 * @author zhangting
 * @since  2026-11-16
 */
public final class ORCmsStatusTracker {
    private static final Log LOGGER = Logger.getLogger(ORCmsStatusTracker.class.getName());
    private static volatile long negativeStatusExpireMs =
            Long.parseLong(PGProperty.CMS_NEGATIVE_STATUS_EXPIRE_MILLIS.getDefaultValue());
    private static final ConcurrentHashMap<String, HostStatusEntry> HOST_STATUS =
            new ConcurrentHashMap<String, HostStatusEntry>();
    private static final CopyOnWriteArrayList<ORCmsEventListener> LISTENERS =
            new CopyOnWriteArrayList<ORCmsEventListener>();
    private static volatile ORCmsNodeStatus clusterStatus = ORCmsNodeStatus.ONLINE;
    private static volatile long clusterStatusSetAtMs = 0L;

    private ORCmsStatusTracker() {
    }

    /**
     * apply CMS events to the global cache and notify listeners
     *
     * @param events CMS events
     */
    public static void apply(List<ORCmsEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }
        for (int i = 0; i < events.size(); i++) {
            applyOne(events.get(i));
        }
    }

    /**
     * whether a host can be used for a new oGRAC connection
     *
     * @param hostSpec host
     * @return true if CMS has not marked it unavailable
     */
    public static boolean isConnectable(HostSpec hostSpec) {
        return isConnectable(hostSpec, negativeStatusExpireMs);
    }

    /**
     * whether a host can be used for a new oGRAC connection
     *
     * @param hostSpec host
     * @param expireMs time a non-ONLINE status is honoured, in ms
     * @return true if CMS has not marked it unavailable
     */
    public static boolean isConnectable(HostSpec hostSpec, long expireMs) {
        if (hostSpec == null) {
            return true;
        }
        String key = key(hostSpec);
        HostStatusEntry entry = HOST_STATUS.get(key);
        if (entry == null || entry.status.isConnectable()) {
            return true;
        }
        if (now() - entry.updatedAtMs > expireMs) {
            HOST_STATUS.remove(key, entry);
            return true;
        }
        return false;
    }

    /**
     * current cluster-wide status
     *
     * @return cluster status
     */
    public static ORCmsNodeStatus getClusterStatus() {
        return currentClusterStatus();
    }

    /**
     * current status of one host
     *
     * @param hostSpec host
     * @return status, or {@link ORCmsNodeStatus#ONLINE} when unknown
     */
    public static ORCmsNodeStatus getHostStatus(HostSpec hostSpec) {
        if (hostSpec == null) {
            return ORCmsNodeStatus.ONLINE;
        }
        HostStatusEntry entry = HOST_STATUS.get(key(hostSpec));
        return entry == null ? ORCmsNodeStatus.ONLINE : entry.status;
    }

    /**
     * register a listener for CMS events
     *
     * @param listener listener
     */
    public static void addListener(ORCmsEventListener listener) {
        if (listener != null) {
            LISTENERS.addIfAbsent(listener);
        }
    }

    /**
     * unregister a CMS event listener
     *
     * @param listener listener
     */
    public static void removeListener(ORCmsEventListener listener) {
        if (listener != null) {
            LISTENERS.remove(listener);
        }
    }

    /**
     * clear cached status, used by tests
     */
    public static void reset() {
        HOST_STATUS.clear();
        clusterStatus = ORCmsNodeStatus.ONLINE;
        clusterStatusSetAtMs = 0L;
        negativeStatusExpireMs = Long.parseLong(PGProperty.CMS_NEGATIVE_STATUS_EXPIRE_MILLIS.getDefaultValue());
        LISTENERS.clear();
    }

    /**
     * set the time a non-ONLINE CMS status is honoured before expiring
     *
     * @param expireMs expire time in milliseconds
     */
    public static void setNegativeStatusExpireMs(long expireMs) {
        negativeStatusExpireMs = expireMs;
    }

    private static void applyOne(ORCmsEvent event) {
        if (event == null) {
            return;
        }
        if (event.getEventType() == ORCmsEventType.CLUSTER) {
            clusterStatus = event.getStatus();
            clusterStatusSetAtMs = now();
            LOGGER.info("CMS cluster status pushed: " + event);
        } else if (event.hasHost()) {
            String hostKey = key(event.toHostSpec());
            HostStatusEntry previous = HOST_STATUS.get(hostKey);
            if (previous == null || event.getEventTimeMs() >= previous.eventTimeMs) {
                HOST_STATUS.put(hostKey, new HostStatusEntry(event.getStatus(), now(), event.getEventTimeMs()));
                LOGGER.info("CMS host status pushed: " + event);
            } else {
                LOGGER.debug("CMS host status ignored (stale): " + event);
            }
        } else {
            LOGGER.info("CMS status pushed without host: " + event);
        }
        notifyListeners(event);
    }

    private static void notifyListeners(ORCmsEvent event) {
        for (int i = 0; i < LISTENERS.size(); i++) {
            ORCmsEventListener listener = LISTENERS.get(i);
            try {
                listener.onCmsEvent(event);
            } catch (IllegalStateException | IllegalArgumentException | IndexOutOfBoundsException e) {
                LOGGER.warn("CMS listener failed: " + e.getMessage());
            }
        }
    }

    private static ORCmsNodeStatus currentClusterStatus() {
        ORCmsNodeStatus status = clusterStatus;
        if (status != ORCmsNodeStatus.ONLINE && now() - clusterStatusSetAtMs > negativeStatusExpireMs) {
            clusterStatus = ORCmsNodeStatus.ONLINE;
            clusterStatusSetAtMs = 0L;
            return ORCmsNodeStatus.ONLINE;
        }
        return status;
    }

    private static long now() {
        return System.currentTimeMillis();
    }

    private static String key(HostSpec hostSpec) {
        String host = hostSpec.getHost() == null ? "" : hostSpec.getHost();
        return host.toLowerCase(Locale.ROOT) + ":" + hostSpec.getPort();
    }

    private static final class HostStatusEntry {
        private final ORCmsNodeStatus status;
        private final long updatedAtMs;
        private final long eventTimeMs;

        private HostStatusEntry(ORCmsNodeStatus status, long updatedAtMs, long eventTimeMs) {
            this.status = status;
            this.updatedAtMs = updatedAtMs;
            this.eventTimeMs = eventTimeMs;
        }
    }

    /**
     * listener for CMS-pushed cluster status events
     */
    public interface ORCmsEventListener {
        /**
         * handle one CMS event
         *
         * @param event CMS event
         */
        void onCmsEvent(ORCmsEvent event);
    }
}
