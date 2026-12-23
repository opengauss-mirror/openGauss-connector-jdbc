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

/**
 * CMS-pushed availability of a node, instance, service or cluster.
 *
 * @author zhangting
 * @since  2026-11-16
 */
public enum ORCmsNodeStatus {
    /**
     * available for new connections
     */
    ONLINE(0, true),

    /**
     * node or instance crashed
     */
    DOWN(1, false),

    /**
     * planned maintenance
     */
    MAINTENANCE(2, false),

    /**
     * service or instance taken offline
     */
    OFFLINE(3, false);

    private final int code;
    private final boolean isConnectable;

    ORCmsNodeStatus(int code, boolean isConnectable) {
        this.code = code;
        this.isConnectable = isConnectable;
    }

    /**
     * protocol code of this status
     *
     * @return protocol code
     */
    public int getCode() {
        return code;
    }

    /**
     * whether the client may connect to this target
     *
     * @return true if connectable
     */
    public boolean isConnectable() {
        return isConnectable;
    }

    /**
     * resolve status from protocol code, defaulting to {@link #ONLINE}
     *
     * @param code protocol code
     * @return status
     */
    public static ORCmsNodeStatus fromCode(int code) {
        ORCmsNodeStatus[] values = values();
        for (int i = 0; i < values.length; i++) {
            ORCmsNodeStatus status = values[i];
            if (status.code == code) {
                return status;
            }
        }
        return ONLINE;
    }
}
