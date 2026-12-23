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
 * CMS cluster-status event type pushed by the server.
 *
 * @author zhangting
 * @since  2026-11-16
 */
public enum ORCmsEventType {
    /**
     * instance status changed, matches oGRAC SRV_CMS_EVT_INSTANCE
     */
    INSTANCE(1),

    /**
     * whole cluster status changed, matches oGRAC SRV_CMS_EVT_CLUSTER
     */
    CLUSTER(2);

    private final int code;

    ORCmsEventType(int code) {
        this.code = code;
    }

    /**
     * protocol code of this event type
     *
     * @return protocol code
     */
    public int getCode() {
        return code;
    }

    /**
     * resolve event type from protocol code, defaulting to {@link #INSTANCE}
     *
     * @param code protocol code
     * @return event type
     */
    public static ORCmsEventType fromCode(int code) {
        ORCmsEventType[] values = values();
        for (int i = 0; i < values.length; i++) {
            ORCmsEventType type = values[i];
            if (type.code == code) {
                return type;
            }
        }
        return INSTANCE;
    }
}
