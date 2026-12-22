package io.jmjlabs.dbredis;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public final class RespCodec {
    private RespCodec() {}

    public static byte[] encode(RespValue val, int protoVersion) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        writeInto(val, protoVersion, out);
        return out.toByteArray();
    }

    private static void writeInto(RespValue val, int proto, ByteArrayOutputStream out) {
        if (val instanceof RespValue.SimpleString ss) {
            writeAscii(out, "+" + sanitizeLine(ss.value()) + "\r\n");
        } else if (val instanceof RespValue.ErrorReply er) {
            writeAscii(out, "-" + sanitizeLine(er.message()) + "\r\n");
        } else if (val instanceof RespValue.IntegerReply ir) {
            writeAscii(out, ":" + ir.value() + "\r\n");
        } else if (val instanceof RespValue.NullReply) {
            if (proto >= 3) {
                writeAscii(out, "_\r\n");
            } else {
                writeAscii(out, "$-1\r\n");
            }
        } else if (val instanceof RespValue.BulkString bs) {
            byte[] raw = bs.value().getBytes(StandardCharsets.UTF_8);
            writeAscii(out, "$" + raw.length + "\r\n");
            out.write(raw, 0, raw.length);
            writeAscii(out, "\r\n");
        } else if (val instanceof RespValue.ArrayReply ar) {
            writeAscii(out, "*" + ar.elements().size() + "\r\n");
            for (RespValue el : ar.elements()) {
                writeInto(el, proto, out);
            }
        } else if (val instanceof RespValue.MapReply mr) {
            if (proto >= 3) {
                writeAscii(out, "%" + mr.entries().size() + "\r\n");
                for (RespValue.MapEntry e : mr.entries()) {
                    writeInto(e.key(), proto, out);
                    writeInto(e.value(), proto, out);
                }
            } else {
                writeAscii(out, "*" + (mr.entries().size() * 2) + "\r\n");
                for (RespValue.MapEntry e : mr.entries()) {
                    writeInto(e.key(), proto, out);
                    writeInto(e.value(), proto, out);
                }
            }
        }
    }

    public static byte[] encodeCommand(List<String> args) {
        List<RespValue> elems = new ArrayList<>(args.size());
        for (String a : args) {
            elems.add(new RespValue.BulkString(a));
        }
        return encode(new RespValue.ArrayReply(elems), 2);
    }

    public static RespValue decode(InputStream in) throws IOException {
        int prefix = in.read();
        if (prefix == -1) {
            return null;
        }
        return switch (prefix) {
            case '+' -> new RespValue.SimpleString(readLine(in));
            case '-' -> new RespValue.ErrorReply(readLine(in));
            case ':' -> new RespValue.IntegerReply(Long.parseLong(readLine(in)));
            case '_' -> {
                readLine(in);
                yield RespValue.NullReply.INSTANCE;
            }
            case '$' -> {
                int len = Integer.parseInt(readLine(in));
                if (len < 0) {
                    yield RespValue.NullReply.INSTANCE;
                }
                byte[] buf = in.readNBytes(len);
                if (buf.length < len) {
                    throw new RedisException("Truncated RESP bulk string");
                }
                expectCrlf(in);
                yield new RespValue.BulkString(new String(buf, StandardCharsets.UTF_8));
            }
            case '*' -> {
                int count = Integer.parseInt(readLine(in));
                if (count < 0) {
                    yield RespValue.NullReply.INSTANCE;
                }
                List<RespValue> items = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    RespValue child = decode(in);
                    if (child == null) {
                        throw new RedisException("Truncated RESP array");
                    }
                    items.add(child);
                }
                yield new RespValue.ArrayReply(items);
            }
            case '%' -> {
                int pairs = Integer.parseInt(readLine(in));
                List<RespValue.MapEntry> entries = new ArrayList<>(pairs);
                for (int i = 0; i < pairs; i++) {
                    RespValue k = decode(in);
                    RespValue v = decode(in);
                    if (k == null || v == null) {
                        throw new RedisException("Truncated RESP3 map");
                    }
                    entries.add(new RespValue.MapEntry(k, v));
                }
                yield new RespValue.MapReply(entries);
            }
            default -> {
                // Support inline telnet-style commands: "PING\r\n"
                String rest = readLine(in);
                String full = ((char) prefix) + rest;
                List<String> tokens = splitCommandLine(full);
                List<RespValue> elems = new ArrayList<>(tokens.size());
                for (String t : tokens) {
                    elems.add(new RespValue.BulkString(t));
                }
                yield new RespValue.ArrayReply(elems);
            }
        };
    }

    public static List<String> splitCommandLine(String line) {
        List<String> out = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean inTok = false;
        char quote = 0;

        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (quote != 0) {
                if (c == '\\' && i + 1 < line.length()) {
                    char esc = line.charAt(++i);
                    switch (esc) {
                        case 'n' -> cur.append('\n');
                        case 'r' -> cur.append('\r');
                        case 't' -> cur.append('\t');
                        default -> cur.append(esc);
                    }
                } else if (c == quote) {
                    quote = 0;
                } else {
                    cur.append(c);
                }
                continue;
            }
            if (c == '"' || c == '\'') {
                quote = c;
                inTok = true;
            } else if (Character.isWhitespace(c)) {
                if (inTok) {
                    out.add(cur.toString());
                    cur.setLength(0);
                    inTok = false;
                }
            } else {
                cur.append(c);
                inTok = true;
            }
        }
        if (quote != 0) {
            throw new RedisException("Unclosed quote in command");
        }
        if (inTok) {
            out.add(cur.toString());
        }
        return out;
    }

    public static String formatPretty(RespValue v) {
        if (v instanceof RespValue.SimpleString ss) {
            return ss.value();
        }
        if (v instanceof RespValue.ErrorReply er) {
            return "(error) " + er.message();
        }
        if (v instanceof RespValue.IntegerReply ir) {
            return "(integer) " + ir.value();
        }
        if (v instanceof RespValue.NullReply) {
            return "(nil)";
        }
        if (v instanceof RespValue.BulkString bs) {
            return "\"" + bs.value().replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
        }
        if (v instanceof RespValue.ArrayReply ar) {
            if (ar.elements().isEmpty()) {
                return "(empty array)";
            }
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < ar.elements().size(); i++) {
                if (i > 0) {
                    sb.append('\n');
                }
                sb.append(i + 1).append(") ").append(formatPretty(ar.elements().get(i)));
            }
            return sb.toString();
        }
        if (v instanceof RespValue.MapReply mr) {
            if (mr.entries().isEmpty()) {
                return "(empty map)";
            }
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < mr.entries().size(); i++) {
                if (i > 0) {
                    sb.append('\n');
                }
                RespValue.MapEntry e = mr.entries().get(i);
                sb.append(i + 1).append("# ").append(formatPretty(e.key())).append(" => ").append(formatPretty(e.value()));
            }
            return sb.toString();
        }
        return "(nil)";
    }

    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream(64);
        while (true) {
            int b = in.read();
            if (b == -1) {
                throw new RedisException("Unexpected EOF in RESP line");
            }
            if (b == '\n') {
                byte[] arr = bos.toByteArray();
                int len = (arr.length > 0 && arr[arr.length - 1] == '\r') ? arr.length - 1 : arr.length;
                return new String(arr, 0, len, StandardCharsets.UTF_8);
            }
            bos.write(b);
        }
    }

    private static void expectCrlf(InputStream in) throws IOException {
        int r = in.read();
        int n = in.read();
        if (r != '\r' || n != '\n') {
            throw new RedisException("Malformed RESP bulk CRLF terminator");
        }
    }

    private static void writeAscii(ByteArrayOutputStream out, String s) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.write(b, 0, b.length);
    }

    private static String sanitizeLine(String s) {
        return s.replace('\r', ' ').replace('\n', ' ');
    }
}
