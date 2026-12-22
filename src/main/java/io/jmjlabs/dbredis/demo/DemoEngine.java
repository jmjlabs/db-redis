package io.jmjlabs.dbredis.demo;

import io.jmjlabs.dbredis.RedisException;
import io.jmjlabs.dbredis.RedisStore;
import io.jmjlabs.dbredis.RespCodec;
import io.jmjlabs.dbredis.RespValue;
import java.nio.charset.StandardCharsets;
import java.util.List;

public final class DemoEngine {
    private long virtualNowMs = 1_766_400_000_000L;
    private RedisStore store = new RedisStore(() -> virtualNowMs);
    private final RedisStore.ClientContext clientCtx = new RedisStore.ClientContext();

    public String dispatchJson(String requestJson) {
        String script = extractJsonString(requestJson, "script", "PING");
        String protoStr = extractJsonString(requestJson, "proto", "3");
        String advStr = extractJsonString(requestJson, "advance_ms", "0");
        boolean reset = "true".equalsIgnoreCase(extractJsonString(requestJson, "reset", "false"));

        if (reset) {
            virtualNowMs = 1_766_400_000_000L;
            store = new RedisStore(() -> virtualNowMs);
        }
        try {
            long adv = Long.parseLong(advStr.trim());
            if (adv > 0) {
                virtualNowMs += adv;
            }
        } catch (RuntimeException ignored) {
            // no clock jump
        }

        if ("3".equals(protoStr.trim())) {
            store.execute(clientCtx, List.of("HELLO", "3"));
        } else {
            store.execute(clientCtx, List.of("HELLO", "2"));
        }

        try {
            StringBuilder out = new StringBuilder();
            int cmdCount = 0;
            for (String rawLine : script.replace("\r\n", "\n").split("\n")) {
                String trimmed = rawLine.trim();
                if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                    continue;
                }
                List<String> args = RespCodec.splitCommandLine(trimmed);
                if (args.isEmpty()) {
                    continue;
                }
                cmdCount++;
                RespValue reply = store.execute(clientCtx, args);
                out.append("db-redis> ").append(trimmed).append('\n')
                        .append(RespCodec.formatPretty(reply)).append("\n\n");
            }

            List<RedisStore.KeySummary> keys = store.snapshotKeys();
            byte[] aof = store.aofBytes();
            String aofPreview = new String(aof, StandardCharsets.UTF_8)
                    .replace("\r", "\\r")
                    .replace("\n", "\\n\n");

            StringBuilder ksJson = new StringBuilder("[");
            for (int i = 0; i < keys.size(); i++) {
                if (i > 0) {
                    ksJson.append(',');
                }
                RedisStore.KeySummary ks = keys.get(i);
                ksJson.append("{\"key\":");
                appendJsonString(ks.key(), ksJson);
                ksJson.append(",\"type\":");
                appendJsonString(ks.type(), ksJson);
                ksJson.append(",\"ttl_ms\":").append(ks.ttlMs());
                ksJson.append(",\"preview\":");
                appendJsonString(ks.preview(), ksJson);
                ksJson.append('}');
            }
            ksJson.append(']');

            StringBuilder resp = new StringBuilder();
            resp.append("{\"ok\":true");
            resp.append(",\"commands_run\":").append(cmdCount);
            resp.append(",\"key_count\":").append(keys.size());
            resp.append(",\"aof_bytes\":").append(aof.length);
            resp.append(",\"now_offset_ms\":").append(virtualNowMs - 1_766_400_000_000L);
            resp.append(",\"output\":");
            appendJsonString(out.toString().trim(), resp);
            resp.append(",\"aof_log\":");
            appendJsonString(aofPreview.trim(), resp);
            resp.append(",\"keys\":").append(ksJson);
            resp.append("}");
            return resp.toString();
        } catch (RedisException ex) {
            StringBuilder resp = new StringBuilder();
            resp.append("{\"ok\":false,\"error\":");
            appendJsonString(ex.getMessage(), resp);
            resp.append("}");
            return resp.toString();
        }
    }

    public static String runCliDemo() {
        DemoEngine eng = new DemoEngine();
        String batch = "HELLO 3\n"
                + "SET session:token \"jwt-2026\" PX 5000 NX\n"
                + "ZADD leaderboard 98.5 \"jinto\" 91.0 \"maya\" 95.0 \"arjun\"\n"
                + "ZRANGE leaderboard 0 -1 WITHSCORES\n"
                + "MULTI\n"
                + "INCR metrics:hits\n"
                + "HSET service:db engine \"Java 25\" durability \"AOF\"\n"
                + "EXEC\n"
                + "HGETALL service:db";

        eng.dispatchJson("{\"script\":\"" + batch.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"}");

        RedisStore fresh = new RedisStore(() -> eng.virtualNowMs);
        fresh.replayAof(eng.store.aofBytes());

        StringBuilder out = new StringBuilder();
        out.append("=== db-redis RESP2/RESP3 Data-Structure Engine, Transactions & AOF Replay ===\n\n");
        for (String ln : batch.split("\n")) {
            RespValue r = eng.store.execute(eng.clientCtx, RespCodec.splitCommandLine(ln));
            out.append("redis> ").append(ln).append("\n").append(RespCodec.formatPretty(r)).append("\n\n");
        }
        out.append("Replayed AOF Into Fresh Store -> Recovered Keys: ").append(fresh.snapshotKeys().size()).append("\n");
        return out.toString();
    }

    private static String extractJsonString(String json, String key, String fallback) {
        if (json == null) {
            return fallback;
        }
        String needle = "\"" + key + "\"";
        int kPos = json.indexOf(needle);
        if (kPos < 0) {
            return fallback;
        }
        int colon = json.indexOf(':', kPos + needle.length());
        if (colon < 0) {
            return fallback;
        }
        int i = colon + 1;
        while (i < json.length() && Character.isWhitespace(json.charAt(i))) {
            i++;
        }
        if (i >= json.length() || json.charAt(i) != '"') {
            return fallback;
        }
        i++;
        StringBuilder sb = new StringBuilder();
        while (i < json.length()) {
            char c = json.charAt(i++);
            if (c == '"') {
                return sb.toString();
            }
            if (c == '\\' && i < json.length()) {
                char esc = json.charAt(i++);
                switch (esc) {
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 't' -> sb.append('\t');
                    case '"' -> sb.append('"');
                    case '\\' -> sb.append('\\');
                    default -> sb.append(esc);
                }
            } else {
                sb.append(c);
            }
        }
        return fallback;
    }

    private static void appendJsonString(String s, StringBuilder sb) {
        sb.append('"');
        if (s != null) {
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                switch (c) {
                    case '"' -> sb.append("\\\"");
                    case '\\' -> sb.append("\\\\");
                    case '\n' -> sb.append("\\n");
                    case '\r' -> sb.append("\\r");
                    case '\t' -> sb.append("\\t");
                    default -> sb.append(c);
                }
            }
        }
        sb.append('"');
    }
}
