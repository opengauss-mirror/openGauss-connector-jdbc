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

import org.postgresql.util.GT;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Parses openGauss {@code LOAD DATA} statements so the driver can translate them into a
 * {@code TRUNCATE TABLE ...} + {@code COPY ... FROM STDIN ...} sequence driven through the COPY
 * sub-protocol.
 *
 * @author zhangting
 * @since  2026-12-26
 */
public final class LoadDataParser {
    private LoadDataParser() {
    }

    /**
     * Parsed representation of a LOAD DATA statement.
     */
    public static final class LoadDataSpec {
        private String tableName;
        private String infile;
        private boolean isTruncate;
        private boolean isReplace;
        private boolean isIgnore;
        private boolean isIgnoreExtraData;

        public String getTableName() {
            return tableName;
        }

        public String getInfile() {
            return infile;
        }

        public boolean isTruncate() {
            return isTruncate;
        }

        public boolean isReplace() {
            return isReplace;
        }

        public boolean isIgnore() {
            return isIgnore;
        }

        public boolean isIgnoreExtraData() {
            return isIgnoreExtraData;
        }
    }

    /**
     * Attempts to parse a {@code LOAD DATA} statement.
     *
     * @param sql the SQL text to inspect
     * @return the parsed statement, or {@code null} if the text is not a LOAD DATA statement
     * @throws SQLException if the text starts with {@code LOAD DATA} but is malformed
     */
    public static LoadDataSpec tryParse(String sql) throws SQLException {
        List<String> tokens = tokenize(sql);
        if (tokens.size() < 2 || !"LOAD".equalsIgnoreCase(tokens.get(0))
                || !"DATA".equalsIgnoreCase(tokens.get(1))) {
            return null;
        }

        LoadDataSpec spec = new LoadDataSpec();
        int idx = 2;
        boolean isFoundIntoTable = false;
        while (idx < tokens.size()) {
            String token = tokens.get(idx);
            if ("INTO".equalsIgnoreCase(token)) {
                if (idx + 1 >= tokens.size() || !"TABLE".equalsIgnoreCase(tokens.get(idx + 1))) {
                    throw syntax();
                }
                idx += 2;
                isFoundIntoTable = true;
                break;
            } else if ("INFILE".equalsIgnoreCase(token)) {
                if (idx + 1 >= tokens.size()) {
                    throw syntax();
                }
                spec.infile = tokens.get(idx + 1);
                idx += 2;
            } else if (isOption(token)) {
                applyOption(spec, token);
                idx++;
            } else {
                throw syntax();
            }
        }

        if (!isFoundIntoTable || idx >= tokens.size()) {
            throw syntax();
        }

        // Qualified table name: ident (. ident)*
        List<String> parts = new ArrayList<>();
        parts.add(tokens.get(idx));
        idx++;
        while (idx + 1 < tokens.size() && ".".equals(tokens.get(idx))) {
            parts.add(tokens.get(idx + 1));
            idx += 2;
        }

        // Remaining tokens are options.
        for (; idx < tokens.size(); idx++) {
            String token = tokens.get(idx);
            if (!isOption(token)) {
                throw syntax();
            }
            applyOption(spec, token);
        }

        spec.tableName = normalizeTableName(parts);
        return spec;
    }

    private static String normalizeTableName(List<String> parts) {
        // A database.schema.table reference is reduced to schema.table because COPY/TRUNCATE operate on
        // the current database. When the name carries more than two components, the leading database
        // qualifier is dropped.
        int start = parts.size() > 2 ? 1 : 0;
        StringBuilder sb = new StringBuilder();
        for (int i = start; i < parts.size(); i++) {
            if (i > start) {
                sb.append('.');
            }
            sb.append(parts.get(i));
        }
        return sb.toString();
    }

    private static boolean isOption(String token) {
        return "TRUNCATE".equalsIgnoreCase(token) || "REPLACE".equalsIgnoreCase(token)
                || "IGNORE".equalsIgnoreCase(token) || "IGNORE_EXTRA_DATA".equalsIgnoreCase(token);
    }

    private static void applyOption(LoadDataSpec spec, String token) {
        if ("TRUNCATE".equalsIgnoreCase(token)) {
            spec.isTruncate = true;
        } else if ("REPLACE".equalsIgnoreCase(token)) {
            spec.isReplace = true;
        } else if ("IGNORE".equalsIgnoreCase(token)) {
            spec.isIgnore = true;
        } else if ("IGNORE_EXTRA_DATA".equalsIgnoreCase(token)) {
            spec.isIgnoreExtraData = true;
        }
    }

    private static PSQLException syntax() {
        return new PSQLException(GT.tr("Invalid LOAD DATA statement"), PSQLState.SYNTAX_ERROR);
    }

    private static List<String> tokenize(String sql) {
        List<String> tokens = new ArrayList<>();
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == ';' || c == '.') {
                // ';' terminates the statement and is ignored; '.' is a name separator.
                if (c == '.') {
                    tokens.add(".");
                }
                i++;
                continue;
            }
            if (c == '\'') {
                StringBuilder sb = new StringBuilder();
                int j = i + 1;
                while (j < n && sql.charAt(j) != '\'') {
                    sb.append(sql.charAt(j));
                    j++;
                }
                tokens.add(sb.toString());
                i = j + 1;
                continue;
            }
            int j = i;
            while (j < n) {
                char d = sql.charAt(j);
                if (Character.isWhitespace(d) || d == '.' || d == '\'' || d == ';') {
                    break;
                }
                j++;
            }
            tokens.add(sql.substring(i, j));
            i = j;
        }
        return tokens;
    }
}
