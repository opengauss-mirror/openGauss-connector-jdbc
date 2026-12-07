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

package org.postgresql.core;

import org.postgresql.PGProperty;
import org.postgresql.log.Log;
import org.postgresql.log.Logger;
import org.postgresql.util.HostSpec;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

public final class ScanRedirectResolver {
    private static final Log LOGGER = Logger.getLogger(ScanRedirectResolver.class.getName());
    private static final int DEFAULT_TIMEOUT_MS = 2000;

    private ScanRedirectResolver() {
    }

    public static HostSpec[] resolve(HostSpec[] hosts, Properties info) {
        if (hosts == null || hosts.length == 0) {
            return hosts;
        }
        if (!PGProperty.ENABLE_SCAN_REDIRECT.getBoolean(info)) {
            return hosts;
        }
        // Fixed SCAN service name; no user-facing scanService property.
        final String service = "ogdb";
        int timeoutMs = DEFAULT_TIMEOUT_MS;
        try {
            timeoutMs = PGProperty.SCAN_REDIRECT_TIMEOUT_MS.getIntNoCheck(info);
            if (timeoutMs <= 0) {
                timeoutMs = DEFAULT_TIMEOUT_MS;
            }
        } catch (Exception ignore) {
            timeoutMs = DEFAULT_TIMEOUT_MS;
        }

        List<HostSpec> expanded = expandDns(hosts);
        /*
         * Align Oracle Net LOAD_BALANCE on SCAN address list: DNS often returns a sticky order
         * (always VIP1 first). Shuffle so entry SCAN Listener is randomized across clients/connects.
         * Then probe in that order; first successful REDIRECT wins (failover to next on failure).
         */
        if (expanded.size() > 1) {
            Collections.shuffle(expanded, ThreadLocalRandom.current());
        }

        List<HostSpec> resolved = new ArrayList<HostSpec>();
        Set<String> seen = new LinkedHashSet<String>();
        boolean singleScanName = (hosts.length == 1);

        for (HostSpec hs : expanded) {
            HostSpec redir = probe(hs, service, timeoutMs);
            if (redir != null) {
                String key = redir.getHost() + ":" + redir.getPort();
                if (seen.add(key)) {
                    resolved.add(redir);
                    if (LOGGER != null) {
                        LOGGER.info("SCAN redirect " + hs + " -> " + redir + " service=" + service);
                    }
                }
                /* Oracle-like: one SCAN name -> stop after first good REDIRECT */
                if (singleScanName) {
                    break;
                }
                continue;
            }
            /* Probe failed: try next SCAN VIP (Oracle address failover). Do not use SCAN VIP as DB host. */
            if (!singleScanName) {
                String key = hs.getHost() + ":" + hs.getPort();
                if (seen.add(key)) {
                    resolved.add(hs);
                }
            }
        }
        if (resolved.isEmpty()) {
            return hosts;
        }
        return resolved.toArray(new HostSpec[0]);
    }

    private static List<HostSpec> expandDns(HostSpec[] hosts) {
        List<HostSpec> out = new ArrayList<HostSpec>();
        Set<String> seen = new LinkedHashSet<String>();
        for (HostSpec hs : hosts) {
            try {
                InetAddress[] addrs = InetAddress.getAllByName(hs.getHost());
                if (addrs == null || addrs.length == 0) {
                    String key = hs.getHost() + ":" + hs.getPort();
                    if (seen.add(key)) {
                        out.add(hs);
                    }
                    continue;
                }
                for (InetAddress a : addrs) {
                    String ip = a.getHostAddress();
                    String key = ip + ":" + hs.getPort();
                    if (seen.add(key)) {
                        out.add(new HostSpec(ip, hs.getPort()));
                    }
                }
            } catch (Exception e) {
                String key = hs.getHost() + ":" + hs.getPort();
                if (seen.add(key)) {
                    out.add(hs);
                }
            }
        }
        return out;
    }

    private static HostSpec probe(HostSpec hs, String service, int timeoutMs) {
        Socket sock = null;
        try {
            sock = new Socket();
            sock.connect(new InetSocketAddress(hs.getHost(), hs.getPort()), timeoutMs);
            sock.setSoTimeout(timeoutMs);
            OutputStream os = sock.getOutputStream();
            InputStream is = sock.getInputStream();
            byte[] req = ("GET " + service + "\n").getBytes(StandardCharsets.US_ASCII);
            os.write(req);
            os.flush();

            byte[] buf = new byte[256];
            int n = is.read(buf);
            if (n <= 0) {
                return null;
            }
            String resp = new String(buf, 0, n, StandardCharsets.US_ASCII).trim();
            if (!resp.regionMatches(true, 0, "REDIRECT ", 0, 9)) {
                return null;
            }
            String[] parts = resp.substring(9).trim().split("\\s+");
            if (parts.length < 2) {
                return null;
            }
            int port = Integer.parseInt(parts[1]);
            if (port <= 0 || port > 65535) {
                return null;
            }
            return new HostSpec(parts[0], port);
        } catch (IOException e) {
            if (LOGGER != null && LOGGER.isDebugEnabled()) {
                LOGGER.debug("SCAN probe failed for " + hs + ": " + e.getMessage());
            }
            return null;
        } catch (RuntimeException e) {
            return null;
        } finally {
            if (sock != null) {
                try {
                    sock.close();
                } catch (IOException ignore) {
                    // ignore
                }
            }
        }
    }
}

