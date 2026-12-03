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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Encode and decode CMS notify payload on the oGRAC stream.
 *
 * @author zhangting
 * @since  2026-11-16
 */
public final class ORCmsNotifyParser {
    private static final Log LOGGER = Logger.getLogger(ORCmsNotifyParser.class.getName());
    private static final int PROTOCOL_VERSION = 1;
    private static final int MAX_EVENTS = 1024;
    private static final int MAX_STRING_LEN = 4096;

    private ORCmsNotifyParser() {
    }

    /**
     * consume {@code remainLen} bytes from the stream and parse CMS events
     *
     * @param orStream data stream
     * @param remainLen payload length
     * @return parsed events, empty when payload is empty or invalid
     * @throws IOException if an I/O error occurs
     */
    public static List<ORCmsEvent> parseFromStream(ORStream orStream, int remainLen) throws IOException {
        if (remainLen <= 0) {
            return Collections.emptyList();
        }
        byte[] payload = orStream.receive(remainLen);
        return parse(payload, orStream.isBigEndian());
    }

    /**
     * parse CMS events from a payload
     *
     * @param payload payload bytes
     * @param isBigEndian true if integers are big-endian
     * @return parsed events
     */
    public static List<ORCmsEvent> parse(byte[] payload, boolean isBigEndian) {
        if (payload == null || payload.length < 8) {
            return Collections.emptyList();
        }
        PayloadReader reader = new PayloadReader(payload, isBigEndian);
        int version = reader.readInt4();
        if (version != PROTOCOL_VERSION) {
            LOGGER.warn("unsupported CMS notify version: " + version);
            return Collections.emptyList();
        }
        int eventCount = reader.readInt4();
        if (eventCount < 0 || eventCount > MAX_EVENTS) {
            LOGGER.warn("invalid CMS event count: " + eventCount);
            return Collections.emptyList();
        }
        List<ORCmsEvent> events = new ArrayList<ORCmsEvent>(eventCount);
        for (int i = 0; i < eventCount; i++) {
            if (!reader.hasRemaining(24)) {
                LOGGER.warn("truncated CMS notify payload at event " + i);
                break;
            }
            events.add(readEvent(reader));
        }
        return events;
    }

    /**
     * encode CMS events into a payload
     *
     * @param events events to encode
     * @param isBigEndian true if integers are big-endian
     * @return payload bytes
     */
    public static byte[] encode(List<ORCmsEvent> events, boolean isBigEndian) {
        List<ORCmsEvent> source = events == null ? Collections.<ORCmsEvent>emptyList() : events;
        PayloadWriter writer = new PayloadWriter(isBigEndian);
        writer.writeInt4(PROTOCOL_VERSION);
        writer.writeInt4(source.size());
        for (int i = 0; i < source.size(); i++) {
            writeEvent(writer, source.get(i));
        }
        return writer.toByteArray();
    }

    private static ORCmsEvent readEvent(PayloadReader reader) {
        ORCmsEventType eventType = ORCmsEventType.fromCode(reader.readInt4());
        ORCmsNodeStatus status = ORCmsNodeStatus.fromCode(reader.readInt4());
        int port = reader.readInt4();
        int instanceId = reader.readInt4();
        String host = reader.readPaddedString();
        String reason = reader.readPaddedString();
        long eventTimeMs = reader.readInt8();
        return new ORCmsEvent(eventType, status, host, port, instanceId, reason, eventTimeMs);
    }

    private static void writeEvent(PayloadWriter writer, ORCmsEvent event) {
        writer.writeInt4(event.getEventType().getCode());
        writer.writeInt4(event.getStatus().getCode());
        writer.writeInt4(event.getPort());
        writer.writeInt4(event.getInstanceId());
        writer.writePaddedString(event.getHost());
        writer.writePaddedString(event.getReason());
        writer.writeInt8(event.getEventTimeMs());
    }

    /**
     * sequential reader over a CMS payload
     */
    private static final class PayloadReader {
        private final byte[] data;
        private final boolean isBigEndian;
        private int offset;

        private PayloadReader(byte[] data, boolean isBigEndian) {
            this.data = data;
            this.isBigEndian = isBigEndian;
            this.offset = 0;
        }

        private boolean hasRemaining(int len) {
            return offset + len <= data.length;
        }

        private int readInt4() {
            if (!hasRemaining(4)) {
                return 0;
            }
            int value;
            if (isBigEndian) {
                value = (data[offset] & 0xFF) << 24 | (data[offset + 1] & 0xFF) << 16
                        | (data[offset + 2] & 0xFF) << 8 | (data[offset + 3] & 0xFF);
            } else {
                value = (data[offset + 3] & 0xFF) << 24 | (data[offset + 2] & 0xFF) << 16
                        | (data[offset + 1] & 0xFF) << 8 | (data[offset] & 0xFF);
            }
            offset += 4;
            return value;
        }

        private long readInt8() {
            if (!hasRemaining(8)) {
                return 0L;
            }
            long high;
            long low;
            if (isBigEndian) {
                high = ((long) readInt4()) & 0xFFFFFFFFL;
                low = ((long) readInt4()) & 0xFFFFFFFFL;
            } else {
                low = ((long) readInt4()) & 0xFFFFFFFFL;
                high = ((long) readInt4()) & 0xFFFFFFFFL;
            }
            return (high << 32) | low;
        }

        private String readPaddedString() {
            int len = readInt4();
            if (len < 0 || len > MAX_STRING_LEN || !hasRemaining(len)) {
                skipPad(len);
                return "";
            }
            String value = new String(data, offset, len, StandardCharsets.UTF_8);
            offset += len;
            skipPad(len);
            return value;
        }

        private void skipPad(int dataLen) {
            if (dataLen <= 0) {
                return;
            }
            int pad = (4 - (dataLen % 4)) % 4;
            if (hasRemaining(pad)) {
                offset += pad;
            } else {
                offset = data.length;
            }
        }
    }

    /**
     * sequential writer for a CMS payload
     */
    private static final class PayloadWriter {
        private final List<byte[]> chunks = new ArrayList<byte[]>();
        private final boolean isBigEndian;
        private int size;

        private PayloadWriter(boolean isBigEndian) {
            this.isBigEndian = isBigEndian;
        }

        private void writeInt4(int value) {
            byte[] bytes = new byte[4];
            if (isBigEndian) {
                bytes[0] = (byte) (value >>> 24);
                bytes[1] = (byte) (value >>> 16);
                bytes[2] = (byte) (value >>> 8);
                bytes[3] = (byte) value;
            } else {
                bytes[0] = (byte) value;
                bytes[1] = (byte) (value >>> 8);
                bytes[2] = (byte) (value >>> 16);
                bytes[3] = (byte) (value >>> 24);
            }
            add(bytes);
        }

        private void writeInt8(long value) {
            if (isBigEndian) {
                writeInt4((int) (value >>> 32));
                writeInt4((int) value);
            } else {
                writeInt4((int) value);
                writeInt4((int) (value >>> 32));
            }
        }

        private void writePaddedString(String value) {
            byte[] bytes = value == null ? new byte[0] : value.getBytes(StandardCharsets.UTF_8);
            writeInt4(bytes.length);
            add(bytes);
            int pad = (4 - (bytes.length % 4)) % 4;
            if (pad > 0) {
                add(new byte[pad]);
            }
        }

        private void add(byte[] bytes) {
            chunks.add(bytes);
            size += bytes.length;
        }

        private byte[] toByteArray() {
            byte[] result = new byte[size];
            int pos = 0;
            for (int i = 0; i < chunks.size(); i++) {
                byte[] chunk = chunks.get(i);
                System.arraycopy(chunk, 0, result, pos, chunk.length);
                pos += chunk.length;
            }
            return result;
        }
    }
}
