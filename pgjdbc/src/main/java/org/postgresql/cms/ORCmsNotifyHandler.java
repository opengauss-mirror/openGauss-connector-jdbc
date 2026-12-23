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

import org.postgresql.core.ORStream;
import org.postgresql.log.Log;
import org.postgresql.log.Logger;
import org.postgresql.util.ORRequestCommand;

import java.io.IOException;
import java.util.List;

/**
 * Consume a CMS notify packet from the oGRAC stream and update the status cache.
 *
 * @author zhangting
 * @since  2026-11-16
 */
public final class ORCmsNotifyHandler {
    private static final Log LOGGER = Logger.getLogger(ORCmsNotifyHandler.class.getName());

    private ORCmsNotifyHandler() {
    }

    /**
     * whether the command is a CMS notify packet
     *
     * @param execCmd package execCmd
     * @return true if CMS notify
     */
    public static boolean isCmsNotify(int execCmd) {
        return execCmd == ORRequestCommand.CMS_NOTIFY;
    }

    /**
     * parse a CMS notify payload and apply it to {@link ORCmsStatusTracker}
     *
     * @param orStream data stream
     * @param remainLen payload length
     * @throws IOException if an I/O error occurs
     */
    public static void handle(ORStream orStream, int remainLen) throws IOException {
        if (remainLen <= 0) {
            return;
        }
        List<ORCmsEvent> events;
        try {
            events = ORCmsNotifyParser.parseFromStream(orStream, remainLen);
        } catch (IOException e) {
            LOGGER.warn("failed to read CMS notify payload: " + e.getMessage());
            throw e;
        }
        if (events.isEmpty()) {
            return;
        }
        ORCmsStatusTracker.apply(events);
    }
}
