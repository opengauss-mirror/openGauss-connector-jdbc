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

import org.postgresql.util.HostSpec;

/**
 * One CMS cluster-status change pushed by the server.
 *
 * @author zhangting
 * @since  2026-11-16
 */
public final class ORCmsEvent {
    private final ORCmsEventType eventType;
    private final ORCmsNodeStatus status;
    private final String host;
    private final int port;
    private final int instanceId;
    private final String reason;
    private final long eventTimeMs;

    /**
     * create a CMS event
     *
     * @param eventType event type
     * @param status availability status
     * @param host host name or IP, empty for cluster-wide events
     * @param port port, 0 when unknown
     * @param instanceId instance id, 0 when unknown
     * @param reason human-readable reason
     * @param eventTimeMs event timestamp in milliseconds
     */
    public ORCmsEvent(ORCmsEventType eventType, ORCmsNodeStatus status, String host, int port,
            int instanceId, String reason, long eventTimeMs) {
        this.eventType = eventType == null ? ORCmsEventType.INSTANCE : eventType;
        this.status = status == null ? ORCmsNodeStatus.ONLINE : status;
        this.host = host == null ? "" : host;
        this.port = port;
        this.instanceId = instanceId;
        this.reason = reason == null ? "" : reason;
        this.eventTimeMs = eventTimeMs;
    }

    /**
     * event type
     *
     * @return event type
     */
    public ORCmsEventType getEventType() {
        return eventType;
    }

    /**
     * availability status
     *
     * @return status
     */
    public ORCmsNodeStatus getStatus() {
        return status;
    }

    /**
     * host name or IP
     *
     * @return host
     */
    public String getHost() {
        return host;
    }

    /**
     * port
     *
     * @return port
     */
    public int getPort() {
        return port;
    }

    /**
     * instance id
     *
     * @return instance id
     */
    public int getInstanceId() {
        return instanceId;
    }

    /**
     * reason text
     *
     * @return reason
     */
    public String getReason() {
        return reason;
    }

    /**
     * event timestamp
     *
     * @return milliseconds
     */
    public long getEventTimeMs() {
        return eventTimeMs;
    }

    /**
     * whether this event identifies a concrete host:port
     *
     * @return true if host and port are present
     */
    public boolean hasHost() {
        return host.length() > 0 && port > 0;
    }

    /**
     * convert to {@link HostSpec}
     *
     * @return host spec
     */
    public HostSpec toHostSpec() {
        return new HostSpec(host, port);
    }

    /**
     * whether new connections to this target are allowed
     *
     * @return true if connectable
     */
    public boolean isConnectable() {
        return status.isConnectable();
    }

    @Override
    public String toString() {
        return "ORCmsEvent{type=" + eventType + ", status=" + status + ", host=" + host
                + ", port=" + port + ", instanceId=" + instanceId + ", reason=" + reason + "}";
    }
}
