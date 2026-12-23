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
import org.postgresql.util.GT;
import org.postgresql.util.HostSpec;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Resolve SCAN listener hosts to redirected Node VIP addresses before handshake.
 *
 * @since 2026-12-01
 */
public final class ScanRedirectResolver {
    private static final Log LOGGER = Logger.getLogger(ScanRedirectResolver.class.getName());

    /* Probe timeout upper bound (10 minutes); align with JDBC int-param hard check style. */
    private static final int MAX_TIMEOUT_MS = 600000;

    private ScanRedirectResolver() {
    }

    /**
     * Parse enableScanRedirect like ODBC/ogconn: trim first token;
     * on/true/1/yes enable; off/false/0/no disable; empty/unknown uses default off.
     *
     * @param info connection properties
     * @return true if SCAN redirect is enabled
     */
    public static boolean isScanRedirectEnabled(Properties info) {
        return parseOnOff(PGProperty.ENABLE_SCAN_REDIRECT.get(info), false);
    }

    /**
     * Parse scanRedirectTimeoutMs with JDBC int-param rules: must be integer in (0, MAX].
     *
     * @param info connection properties
     * @return timeout in milliseconds
     * @throws PSQLException if the value is missing, not an integer, or out of range
     */
    public static int getScanRedirectTimeoutMs(Properties info) throws PSQLException {
        int timeoutMs = PGProperty.SCAN_REDIRECT_TIMEOUT_MS.getInt(info);
        if (timeoutMs <= 0 || timeoutMs > MAX_TIMEOUT_MS) {
            throw new PSQLException(GT.tr(
                    "{0} parameter value must be an integer in (0, {1}] but was: {2}",
                    PGProperty.SCAN_REDIRECT_TIMEOUT_MS.getName(),
                    Integer.valueOf(MAX_TIMEOUT_MS),
                    Integer.valueOf(timeoutMs)),
                PSQLState.INVALID_PARAMETER_VALUE);
        }
        return timeoutMs;
    }

    /**
     * Align with ogconn_parse_onoff / ogodbc_parse_onoff.
     *
     * @param v raw property value
     * @param isDefaultOn value used when the token is empty or unknown
     * @return parsed on/off result
     */
    static boolean parseOnOff(String v, boolean isDefaultOn) {
        String tok = firstToken(v);
        if (tok.isEmpty()) {
            return isDefaultOn;
        }
        if ("0".equalsIgnoreCase(tok) || "off".equalsIgnoreCase(tok)
                || "false".equalsIgnoreCase(tok) || "no".equalsIgnoreCase(tok)) {
            return false;
        }
        if ("1".equalsIgnoreCase(tok) || "on".equalsIgnoreCase(tok)
                || "true".equalsIgnoreCase(tok) || "yes".equalsIgnoreCase(tok)) {
            return true;
        }
        return isDefaultOn;
    }

    private static String firstToken(String v) {
        if (v == null) {
            return "";
        }
        int start = 0;
        int end = v.length();
        while (start < end) {
            char c = v.charAt(start);
            if (c != ' ' && c != '\t' && c != '\r' && c != '\n') {
                break;
            }
            start++;
        }
        int i = start;
        while (i < end) {
            char c = v.charAt(i);
            if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                break;
            }
            i++;
        }
        return start >= i ? "" : v.substring(start, i);
    }

    /**
     * Probe SCAN hosts and replace them with redirected Node VIP addresses.
     *
     * @param hosts original host list
     * @param info connection properties
     * @return redirected hosts, or the original hosts when redirect is disabled or no probe succeeds
     * @throws SQLException if scanRedirectTimeoutMs is invalid
     */
    public static HostSpec[] resolve(HostSpec[] hosts, Properties info) throws SQLException {
        if (hosts == null || hosts.length == 0) {
            return hosts;
        }
        if (!isScanRedirectEnabled(info)) {
            return hosts;
        }

        // Fixed SCAN service name; no user-facing scanService property.
        final String service = "ogdb";
        int timeoutMs = getScanRedirectTimeoutMs(info);
        List<HostSpec> expanded = expandDns(hosts);

        /*
         * Align Oracle Net LOAD_BALANCE on SCAN address list: DNS often returns a sticky order
         * (always VIP1 first). Shuffle so entry SCAN Listener is randomized across clients/connects.
         * Then probe in that order; first successful REDIRECT wins (failover to next on failure).
         */
        if (expanded.size() > 1) {
            Collections.shuffle(expanded, ThreadLocalRandom.current());
        }
        return probeAll(hosts, expanded, service, timeoutMs);
    }

    private static HostSpec[] probeAll(HostSpec[] hosts, List<HostSpec> expanded, String service, int timeoutMs) {
        List<HostSpec> resolved = new ArrayList<HostSpec>();
        Set<String> seen = new LinkedHashSet<String>();
        boolean isSingleScanName = (hosts.length == 1);

        for (HostSpec hs : expanded) {
            HostSpec redir = probe(hs, service, timeoutMs);
            if (redir != null) {
                addRedirect(resolved, seen, hs, redir, service);
                /* Oracle-like: one SCAN name -> stop after first good REDIRECT */
                if (isSingleScanName) {
                    break;
                }
                continue;
            }

            /* Probe failed: try next SCAN VIP (Oracle address failover). Do not use SCAN VIP as DB host. */
            addOriginalOnFailover(resolved, seen, hs, isSingleScanName);
        }
        if (resolved.isEmpty()) {
            return hosts;
        }
        return resolved.toArray(new HostSpec[0]);
    }

    private static void addRedirect(List<HostSpec> resolved, Set<String> seen, HostSpec hs, HostSpec redir,
            String service) {
        String key = redir.getHost() + ":" + redir.getPort();
        if (!seen.add(key)) {
            return;
        }
        resolved.add(redir);
        if (LOGGER != null && LOGGER.isInfoEnabled()) {
            LOGGER.info("SCAN redirect " + hs + " -> " + redir + " service=" + service);
        }
    }

    private static void addOriginalOnFailover(List<HostSpec> resolved, Set<String> seen, HostSpec hs,
            boolean isSingleScanName) {
        if (isSingleScanName) {
            return;
        }
        String key = hs.getHost() + ":" + hs.getPort();
        if (seen.add(key)) {
            resolved.add(hs);
        }
    }

    private static List<HostSpec> expandDns(HostSpec[] hosts) {
        List<HostSpec> out = new ArrayList<HostSpec>();
        Set<String> seen = new LinkedHashSet<String>();
        for (HostSpec hs : hosts) {
            expandOneHost(hs, out, seen);
        }
        return out;
    }

    private static void expandOneHost(HostSpec hs, List<HostSpec> out, Set<String> seen) {
        try {
            InetAddress[] addrs = InetAddress.getAllByName(hs.getHost());
            if (addrs == null || addrs.length == 0) {
                addUnique(out, seen, hs.getHost(), hs.getPort());
                return;
            }
            for (InetAddress a : addrs) {
                addUnique(out, seen, a.getHostAddress(), hs.getPort());
            }
        } catch (UnknownHostException e) {
            addUnique(out, seen, hs.getHost(), hs.getPort());
        } catch (SecurityException e) {
            addUnique(out, seen, hs.getHost(), hs.getPort());
        }
    }

    private static void addUnique(List<HostSpec> out, Set<String> seen, String host, int port) {
        String key = host + ":" + port;
        if (seen.add(key)) {
            out.add(new HostSpec(host, port));
        }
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
            return parseRedirect(buf, n);
        } catch (IOException e) {
            logProbeFailure(hs, e);
            return null;
        } finally {
            closeQuietly(sock);
        }
    }

    private static HostSpec parseRedirect(byte[] buf, int n) {
        String resp = new String(buf, 0, n, StandardCharsets.US_ASCII).trim();
        if (!resp.regionMatches(true, 0, "REDIRECT ", 0, 9)) {
            return null;
        }
        String[] parts = resp.substring(9).trim().split("\\s+");
        if (parts.length < 2) {
            return null;
        }
        int port;
        try {
            port = Integer.parseInt(parts[1]);
        } catch (NumberFormatException e) {
            return null;
        }
        if (port <= 0 || port > 65535) {
            return null;
        }
        return new HostSpec(parts[0], port);
    }

    private static void logProbeFailure(HostSpec hs, IOException e) {
        if (LOGGER != null && LOGGER.isDebugEnabled()) {
            LOGGER.debug("SCAN probe failed for " + hs + ": " + e.getMessage());
        }
    }

    private static void closeQuietly(Socket sock) {
        if (sock == null) {
            return;
        }
        try {
            sock.close();
        } catch (IOException ignore) {
            // ignore
        }
    }
}
