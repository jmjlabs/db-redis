package io.jmjlabs.dbredis;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

public final class RedisStore {
    private static final String WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value";

    public enum ValueType {
        STRING("string"),
        LIST("list"),
        HASH("hash"),
        ZSET("zset");

        private final String redisName;

        ValueType(String redisName) {
            this.redisName = redisName;
        }

        public String redisName() {
            return redisName;
        }
    }

    private record ZEntry(String member, double score) implements Comparable<ZEntry> {
        @Override
        public int compareTo(ZEntry o) {
            int c = Double.compare(this.score, o.score);
            return c != 0 ? c : this.member.compareTo(o.member);
        }
    }

    private static final class ZSetData {
        final Map<String, Double> scores = new HashMap<>();
        final TreeSet<ZEntry> ordered = new TreeSet<>();

        boolean add(String member, double score) {
            Double old = scores.put(member, score);
            if (old != null) {
                ordered.remove(new ZEntry(member, old));
                ordered.add(new ZEntry(member, score));
                return false;
            }
            ordered.add(new ZEntry(member, score));
            return true;
        }

        boolean remove(String member) {
            Double old = scores.remove(member);
            if (old == null) {
                return false;
            }
            ordered.remove(new ZEntry(member, old));
            return true;
        }
    }

    private static final class Entry {
        final ValueType type;
        String strVal;
        Deque<String> listVal;
        Map<String, String> hashVal;
        ZSetData zsetVal;
        long expireAtMs; // <= 0 means persistent

        Entry(ValueType type) {
            this.type = type;
        }
    }

    public static final class ClientContext {
        private int protoVersion = 2;
        private boolean inMulti;
        private final List<List<String>> txQueue = new ArrayList<>();

        public int protoVersion() {
            return protoVersion;
        }
    }

    public record KeySummary(String key, String type, long ttlMs, String preview) {}

    private final Map<String, Entry> db = new LinkedHashMap<>();
    private final LongSupplier clockMs;
    private final ByteArrayOutputStream inMemoryAof = new ByteArrayOutputStream();
    private Consumer<byte[]> aofSink;
    private boolean replaying;
    private long commandsProcessed;
    private long expiredKeys;

    public RedisStore() {
        this(System::currentTimeMillis);
    }

    public RedisStore(LongSupplier clockMs) {
        this.clockMs = clockMs;
    }

    public synchronized void setAofSink(Consumer<byte[]> sink) {
        this.aofSink = sink;
    }

    public synchronized byte[] aofBytes() {
        return inMemoryAof.toByteArray();
    }

    public synchronized void replayAof(byte[] rawAof) {
        if (rawAof == null || rawAof.length == 0) {
            return;
        }
        replaying = true;
        ClientContext ctx = new ClientContext();
        try {
            ByteArrayInputStream in = new ByteArrayInputStream(rawAof);
            while (true) {
                RespValue frame = RespCodec.decode(in);
                if (frame == null) {
                    break;
                }
                if (frame instanceof RespValue.ArrayReply arr) {
                    List<String> args = new ArrayList<>(arr.elements().size());
                    for (RespValue el : arr.elements()) {
                        if (el instanceof RespValue.BulkString bs) {
                            args.add(bs.value());
                        } else if (el instanceof RespValue.SimpleString ss) {
                            args.add(ss.value());
                        }
                    }
                    if (!args.isEmpty()) {
                        execute(ctx, args);
                    }
                }
            }
        } catch (IOException ex) {
            throw new RedisException("Failed to replay AOF stream: " + ex.getMessage());
        } finally {
            replaying = false;
        }
    }

    public synchronized List<KeySummary> snapshotKeys() {
        purgeExpiredSweep();
        long now = clockMs.getAsLong();
        List<KeySummary> out = new ArrayList<>(db.size());
        for (var e : db.entrySet()) {
            Entry ent = e.getValue();
            long ttl = ent.expireAtMs <= 0 ? -1L : Math.max(0L, ent.expireAtMs - now);
            String preview = switch (ent.type) {
                case STRING -> "\"" + ent.strVal + "\"";
                case LIST -> "len=" + ent.listVal.size();
                case HASH -> "fields=" + ent.hashVal.size();
                case ZSET -> "members=" + ent.zsetVal.scores.size();
            };
            out.add(new KeySummary(e.getKey(), ent.type.redisName(), ttl, preview));
        }
        return out;
    }

    public synchronized RespValue execute(ClientContext ctx, List<String> args) {
        if (args == null || args.isEmpty()) {
            return RespValue.err("ERR empty command");
        }
        commandsProcessed++;
        String cmd = args.get(0).toUpperCase(Locale.ROOT);

        if (ctx.inMulti && !"EXEC".equals(cmd) && !"DISCARD".equals(cmd) && !"MULTI".equals(cmd)) {
            ctx.txQueue.add(List.copyOf(args));
            return new RespValue.SimpleString("QUEUED");
        }

        return switch (cmd) {
            case "PING" -> args.size() >= 2 ? RespValue.bulk(args.get(1)) : new RespValue.SimpleString("PONG");
            case "ECHO" -> checkExact(args, 2) ? RespValue.bulk(args.get(1)) : arityErr(cmd);
            case "HELLO" -> handleHello(ctx, args);
            case "MULTI" -> {
                if (ctx.inMulti) {
                    yield RespValue.err("ERR MULTI calls can not be nested");
                }
                ctx.inMulti = true;
                ctx.txQueue.clear();
                yield RespValue.ok();
            }
            case "DISCARD" -> {
                if (!ctx.inMulti) {
                    yield RespValue.err("ERR DISCARD without MULTI");
                }
                ctx.inMulti = false;
                ctx.txQueue.clear();
                yield RespValue.ok();
            }
            case "EXEC" -> {
                if (!ctx.inMulti) {
                    yield RespValue.err("ERR EXEC without MULTI");
                }
                ctx.inMulti = false;
                List<List<String>> batch = new ArrayList<>(ctx.txQueue);
                ctx.txQueue.clear();
                List<RespValue> replies = new ArrayList<>(batch.size());
                for (List<String> queued : batch) {
                    replies.add(execute(ctx, queued));
                }
                yield new RespValue.ArrayReply(replies);
            }
            case "SET" -> handleSet(args);
            case "GET" -> handleGet(args);
            case "MSET" -> handleMset(args);
            case "MGET" -> handleMget(args);
            case "APPEND" -> handleAppend(args);
            case "STRLEN" -> handleStrlen(args);
            case "INCR" -> handleIncrBy(args, 1L, false);
            case "DECR" -> handleIncrBy(args, -1L, false);
            case "INCRBY" -> handleIncrBy(args, 0L, true);
            case "DEL" -> handleDel(args);
            case "EXISTS" -> handleExists(args);
            case "EXPIRE" -> handleExpire(args, 1000L);
            case "PEXPIRE" -> handleExpire(args, 1L);
            case "PEXPIREAT" -> {
                if (!checkExact(args, 3)) {
                    yield arityErr("pexpireat");
                }
                Entry e = getLiveEntry(args.get(1));
                if (e == null) {
                    yield RespValue.num(0);
                }
                e.expireAtMs = parsePositiveLong(args.get(2));
                yield RespValue.num(1);
            }
            case "TTL" -> handleTtl(args, true);
            case "PTTL" -> handleTtl(args, false);
            case "PERSIST" -> handlePersist(args);
            case "TYPE" -> handleType(args);
            case "KEYS" -> handleKeys();
            case "DBSIZE" -> {
                purgeExpiredSweep();
                yield RespValue.num(db.size());
            }
            case "FLUSHDB", "FLUSHALL" -> {
                db.clear();
                recordAof(List.of("FLUSHDB"));
                yield RespValue.ok();
            }
            case "LPUSH" -> handleListPush(args, true);
            case "RPUSH" -> handleListPush(args, false);
            case "LPOP" -> handleListPop(args, true);
            case "RPOP" -> handleListPop(args, false);
            case "LLEN" -> handleLlen(args);
            case "LRANGE" -> handleLrange(args);
            case "HSET" -> handleHset(args);
            case "HGET" -> handleHget(args);
            case "HDEL" -> handleHdel(args);
            case "HLEN" -> handleHlen(args);
            case "HGETALL" -> handleHgetAll(args);
            case "ZADD" -> handleZadd(args);
            case "ZSCORE" -> handleZscore(args);
            case "ZCARD" -> handleZcard(args);
            case "ZREM" -> handleZrem(args);
            case "ZRANGE" -> handleZrange(args);
            case "INFO" -> handleInfo(ctx);
            case "COMMAND" -> new RespValue.ArrayReply(List.of());
            case "QUIT" -> RespValue.ok();
            default -> RespValue.err("ERR unknown command '" + args.get(0) + "'");
        };
    }

    private RespValue handleHello(ClientContext ctx, List<String> args) {
        if (args.size() >= 2) {
            if ("3".equals(args.get(1))) {
                ctx.protoVersion = 3;
            } else if ("2".equals(args.get(1))) {
                ctx.protoVersion = 2;
            } else {
                return RespValue.err("NOPROTO unsupported protocol version");
            }
        }
        return new RespValue.MapReply(List.of(
                new RespValue.MapEntry(RespValue.bulk("server"), RespValue.bulk("db-redis")),
                new RespValue.MapEntry(RespValue.bulk("version"), RespValue.bulk("1.0.0")),
                new RespValue.MapEntry(RespValue.bulk("proto"), RespValue.num(ctx.protoVersion))
        ));
    }

    private RespValue handleSet(List<String> args) {
        if (args.size() < 3) {
            return arityErr("set");
        }
        String key = args.get(1);
        String val = args.get(2);
        boolean nx = false;
        boolean xx = false;
        long expireAt = 0L;
        long now = clockMs.getAsLong();

        for (int i = 3; i < args.size(); i++) {
            String opt = args.get(i).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "EX" -> {
                    if (i + 1 >= args.size()) {
                        return RespValue.err("ERR syntax error");
                    }
                    long sec = parsePositiveLong(args.get(++i));
                    if (sec <= 0) {
                        return RespValue.err("ERR invalid expire time in 'set' command");
                    }
                    expireAt = now + (sec * 1000L);
                }
                case "PX" -> {
                    if (i + 1 >= args.size()) {
                        return RespValue.err("ERR syntax error");
                    }
                    long ms = parsePositiveLong(args.get(++i));
                    if (ms <= 0) {
                        return RespValue.err("ERR invalid expire time in 'set' command");
                    }
                    expireAt = now + ms;
                }
                case "PXAT" -> {
                    if (i + 1 >= args.size()) {
                        return RespValue.err("ERR syntax error");
                    }
                    expireAt = parsePositiveLong(args.get(++i));
                }
                default -> {
                    return RespValue.err("ERR syntax error");
                }
            }
        }
        if (nx && xx) {
            return RespValue.err("ERR XX and NX options at the same time are not compatible");
        }

        Entry existing = getLiveEntry(key);
        if (nx && existing != null) {
            return RespValue.NullReply.INSTANCE;
        }
        if (xx && existing == null) {
            return RespValue.NullReply.INSTANCE;
        }

        Entry ent = new Entry(ValueType.STRING);
        ent.strVal = val;
        ent.expireAtMs = expireAt;
        db.put(key, ent);

        if (expireAt > 0) {
            recordAof(List.of("SET", key, val, "PXAT", Long.toString(expireAt)));
        } else {
            recordAof(List.of("SET", key, val));
        }
        return RespValue.ok();
    }

    private RespValue handleGet(List<String> args) {
        if (!checkExact(args, 2)) {
            return arityErr("get");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.NullReply.INSTANCE;
        }
        if (e.type != ValueType.STRING) {
            return RespValue.err(WRONGTYPE);
        }
        return RespValue.bulk(e.strVal);
    }

    private RespValue handleMset(List<String> args) {
        if (args.size() < 3 || (args.size() - 1) % 2 != 0) {
            return arityErr("mset");
        }
        for (int i = 1; i < args.size(); i += 2) {
            Entry e = new Entry(ValueType.STRING);
            e.strVal = args.get(i + 1);
            db.put(args.get(i), e);
        }
        recordAof(args);
        return RespValue.ok();
    }

    private RespValue handleMget(List<String> args) {
        if (args.size() < 2) {
            return arityErr("mget");
        }
        List<RespValue> out = new ArrayList<>(args.size() - 1);
        for (int i = 1; i < args.size(); i++) {
            Entry e = getLiveEntry(args.get(i));
            if (e == null || e.type != ValueType.STRING) {
                out.add(RespValue.NullReply.INSTANCE);
            } else {
                out.add(RespValue.bulk(e.strVal));
            }
        }
        return new RespValue.ArrayReply(out);
    }

    private RespValue handleAppend(List<String> args) {
        if (!checkExact(args, 3)) {
            return arityErr("append");
        }
        String k = args.get(1);
        Entry e = getLiveEntry(k);
        if (e == null) {
            e = new Entry(ValueType.STRING);
            e.strVal = args.get(2);
            db.put(k, e);
        } else if (e.type != ValueType.STRING) {
            return RespValue.err(WRONGTYPE);
        } else {
            e.strVal = e.strVal + args.get(2);
        }
        recordAof(args);
        return RespValue.num(e.strVal.length());
    }

    private RespValue handleStrlen(List<String> args) {
        if (!checkExact(args, 2)) {
            return arityErr("strlen");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.num(0);
        }
        if (e.type != ValueType.STRING) {
            return RespValue.err(WRONGTYPE);
        }
        return RespValue.num(e.strVal.length());
    }

    private RespValue handleIncrBy(List<String> args, long fixedDelta, boolean parseArg) {
        int want = parseArg ? 3 : 2;
        if (!checkExact(args, want)) {
            return arityErr(args.get(0));
        }
        long delta = fixedDelta;
        if (parseArg) {
            try {
                delta = Long.parseLong(args.get(2));
            } catch (NumberFormatException ex) {
                return RespValue.err("ERR value is not an integer or out of range");
            }
        }
        String k = args.get(1);
        Entry e = getLiveEntry(k);
        long cur = 0L;
        if (e != null) {
            if (e.type != ValueType.STRING) {
                return RespValue.err(WRONGTYPE);
            }
            try {
                cur = Long.parseLong(e.strVal);
            } catch (NumberFormatException ex) {
                return RespValue.err("ERR value is not an integer or out of range");
            }
        } else {
            e = new Entry(ValueType.STRING);
            db.put(k, e);
        }
        long next;
        try {
            next = Math.addExact(cur, delta);
        } catch (ArithmeticException ex) {
            return RespValue.err("ERR increment or decrement would overflow");
        }
        e.strVal = Long.toString(next);
        recordAof(List.of("SET", k, e.strVal));
        return RespValue.num(next);
    }

    private RespValue handleDel(List<String> args) {
        if (args.size() < 2) {
            return arityErr("del");
        }
        long removed = 0;
        for (int i = 1; i < args.size(); i++) {
            if (getLiveEntry(args.get(i)) != null) {
                db.remove(args.get(i));
                removed++;
            }
        }
        if (removed > 0) {
            recordAof(args);
        }
        return RespValue.num(removed);
    }

    private RespValue handleExists(List<String> args) {
        if (args.size() < 2) {
            return arityErr("exists");
        }
        long count = 0;
        for (int i = 1; i < args.size(); i++) {
            if (getLiveEntry(args.get(i)) != null) {
                count++;
            }
        }
        return RespValue.num(count);
    }

    private RespValue handleExpire(List<String> args, long unitMultiplierMs) {
        if (!checkExact(args, 3)) {
            return arityErr(args.get(0));
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.num(0);
        }
        long dur;
        try {
            dur = Long.parseLong(args.get(2));
        } catch (NumberFormatException ex) {
            return RespValue.err("ERR value is not an integer or out of range");
        }
        if (dur <= 0) {
            db.remove(args.get(1));
            recordAof(List.of("DEL", args.get(1)));
            return RespValue.num(1);
        }
        e.expireAtMs = clockMs.getAsLong() + (dur * unitMultiplierMs);
        recordAof(List.of("PEXPIREAT", args.get(1), Long.toString(e.expireAtMs)));
        return RespValue.num(1);
    }

    private RespValue handleTtl(List<String> args, boolean seconds) {
        if (!checkExact(args, 2)) {
            return arityErr(args.get(0));
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.num(-2L);
        }
        if (e.expireAtMs <= 0) {
            return RespValue.num(-1L);
        }
        long remMs = Math.max(0L, e.expireAtMs - clockMs.getAsLong());
        return RespValue.num(seconds ? (remMs / 1000L) : remMs);
    }

    private RespValue handlePersist(List<String> args) {
        if (!checkExact(args, 2)) {
            return arityErr("persist");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null || e.expireAtMs <= 0) {
            return RespValue.num(0);
        }
        e.expireAtMs = 0L;
        recordAof(args);
        return RespValue.num(1);
    }

    private RespValue handleType(List<String> args) {
        if (!checkExact(args, 2)) {
            return arityErr("type");
        }
        Entry e = getLiveEntry(args.get(1));
        return new RespValue.SimpleString(e == null ? "none" : e.type.redisName());
    }

    private RespValue handleKeys() {
        purgeExpiredSweep();
        List<RespValue> ks = new ArrayList<>(db.size());
        for (String k : db.keySet()) {
            ks.add(RespValue.bulk(k));
        }
        return new RespValue.ArrayReply(ks);
    }

    private RespValue handleListPush(List<String> args, boolean left) {
        if (args.size() < 3) {
            return arityErr(args.get(0));
        }
        String k = args.get(1);
        Entry e = getLiveEntry(k);
        if (e == null) {
            e = new Entry(ValueType.LIST);
            e.listVal = new ArrayDeque<>();
            db.put(k, e);
        } else if (e.type != ValueType.LIST) {
            return RespValue.err(WRONGTYPE);
        }
        for (int i = 2; i < args.size(); i++) {
            if (left) {
                e.listVal.addFirst(args.get(i));
            } else {
                e.listVal.addLast(args.get(i));
            }
        }
        recordAof(args);
        return RespValue.num(e.listVal.size());
    }

    private RespValue handleListPop(List<String> args, boolean left) {
        if (!checkExact(args, 2)) {
            return arityErr(args.get(0));
        }
        String k = args.get(1);
        Entry e = getLiveEntry(k);
        if (e == null) {
            return RespValue.NullReply.INSTANCE;
        }
        if (e.type != ValueType.LIST) {
            return RespValue.err(WRONGTYPE);
        }
        String v = left ? e.listVal.pollFirst() : e.listVal.pollLast();
        if (e.listVal.isEmpty()) {
            db.remove(k);
        }
        recordAof(args);
        return RespValue.bulk(v);
    }

    private RespValue handleLlen(List<String> args) {
        if (!checkExact(args, 2)) {
            return arityErr("llen");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.num(0);
        }
        if (e.type != ValueType.LIST) {
            return RespValue.err(WRONGTYPE);
        }
        return RespValue.num(e.listVal.size());
    }

    private RespValue handleLrange(List<String> args) {
        if (!checkExact(args, 4)) {
            return arityErr("lrange");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return new RespValue.ArrayReply(List.of());
        }
        if (e.type != ValueType.LIST) {
            return RespValue.err(WRONGTYPE);
        }
        int start;
        int stop;
        try {
            start = Integer.parseInt(args.get(2));
            stop = Integer.parseInt(args.get(3));
        } catch (NumberFormatException ex) {
            return RespValue.err("ERR value is not an integer or out of range");
        }
        List<String> items = new ArrayList<>(e.listVal);
        int size = items.size();
        if (start < 0) {
            start = size + start;
        }
        if (stop < 0) {
            stop = size + stop;
        }
        start = Math.max(0, start);
        if (start >= size || stop < start) {
            return new RespValue.ArrayReply(List.of());
        }
        stop = Math.min(size - 1, stop);
        List<RespValue> slice = new ArrayList<>(stop - start + 1);
        for (int i = start; i <= stop; i++) {
            slice.add(RespValue.bulk(items.get(i)));
        }
        return new RespValue.ArrayReply(slice);
    }

    private RespValue handleHset(List<String> args) {
        if (args.size() < 4 || (args.size() - 2) % 2 != 0) {
            return arityErr("hset");
        }
        String k = args.get(1);
        Entry e = getLiveEntry(k);
        if (e == null) {
            e = new Entry(ValueType.HASH);
            e.hashVal = new LinkedHashMap<>();
            db.put(k, e);
        } else if (e.type != ValueType.HASH) {
            return RespValue.err(WRONGTYPE);
        }
        long added = 0;
        for (int i = 2; i < args.size(); i += 2) {
            if (e.hashVal.put(args.get(i), args.get(i + 1)) == null) {
                added++;
            }
        }
        recordAof(args);
        return RespValue.num(added);
    }

    private RespValue handleHget(List<String> args) {
        if (!checkExact(args, 3)) {
            return arityErr("hget");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.NullReply.INSTANCE;
        }
        if (e.type != ValueType.HASH) {
            return RespValue.err(WRONGTYPE);
        }
        return RespValue.bulk(e.hashVal.get(args.get(2)));
    }

    private RespValue handleHdel(List<String> args) {
        if (args.size() < 3) {
            return arityErr("hdel");
        }
        String k = args.get(1);
        Entry e = getLiveEntry(k);
        if (e == null) {
            return RespValue.num(0);
        }
        if (e.type != ValueType.HASH) {
            return RespValue.err(WRONGTYPE);
        }
        long deleted = 0;
        for (int i = 2; i < args.size(); i++) {
            if (e.hashVal.remove(args.get(i)) != null) {
                deleted++;
            }
        }
        if (e.hashVal.isEmpty()) {
            db.remove(k);
        }
        if (deleted > 0) {
            recordAof(args);
        }
        return RespValue.num(deleted);
    }

    private RespValue handleHlen(List<String> args) {
        if (!checkExact(args, 2)) {
            return arityErr("hlen");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.num(0);
        }
        if (e.type != ValueType.HASH) {
            return RespValue.err(WRONGTYPE);
        }
        return RespValue.num(e.hashVal.size());
    }

    private RespValue handleHgetAll(List<String> args) {
        if (!checkExact(args, 2)) {
            return arityErr("hgetall");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return new RespValue.MapReply(List.of());
        }
        if (e.type != ValueType.HASH) {
            return RespValue.err(WRONGTYPE);
        }
        List<RespValue.MapEntry> pairs = new ArrayList<>(e.hashVal.size());
        for (var kv : e.hashVal.entrySet()) {
            pairs.add(new RespValue.MapEntry(RespValue.bulk(kv.getKey()), RespValue.bulk(kv.getValue())));
        }
        return new RespValue.MapReply(pairs);
    }

    private RespValue handleZadd(List<String> args) {
        if (args.size() < 4 || (args.size() - 2) % 2 != 0) {
            return arityErr("zadd");
        }
        String k = args.get(1);
        Entry e = getLiveEntry(k);
        if (e == null) {
            e = new Entry(ValueType.ZSET);
            e.zsetVal = new ZSetData();
            db.put(k, e);
        } else if (e.type != ValueType.ZSET) {
            return RespValue.err(WRONGTYPE);
        }
        long added = 0;
        for (int i = 2; i < args.size(); i += 2) {
            double sc;
            try {
                sc = Double.parseDouble(args.get(i));
            } catch (NumberFormatException ex) {
                return RespValue.err("ERR value is not a valid float");
            }
            if (e.zsetVal.add(args.get(i + 1), sc)) {
                added++;
            }
        }
        recordAof(args);
        return RespValue.num(added);
    }

    private RespValue handleZscore(List<String> args) {
        if (!checkExact(args, 3)) {
            return arityErr("zscore");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.NullReply.INSTANCE;
        }
        if (e.type != ValueType.ZSET) {
            return RespValue.err(WRONGTYPE);
        }
        Double sc = e.zsetVal.scores.get(args.get(2));
        return sc == null ? RespValue.NullReply.INSTANCE : RespValue.bulk(formatScore(sc));
    }

    private RespValue handleZcard(List<String> args) {
        if (!checkExact(args, 2)) {
            return arityErr("zcard");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return RespValue.num(0);
        }
        if (e.type != ValueType.ZSET) {
            return RespValue.err(WRONGTYPE);
        }
        return RespValue.num(e.zsetVal.scores.size());
    }

    private RespValue handleZrem(List<String> args) {
        if (args.size() < 3) {
            return arityErr("zrem");
        }
        String k = args.get(1);
        Entry e = getLiveEntry(k);
        if (e == null) {
            return RespValue.num(0);
        }
        if (e.type != ValueType.ZSET) {
            return RespValue.err(WRONGTYPE);
        }
        long removed = 0;
        for (int i = 2; i < args.size(); i++) {
            if (e.zsetVal.remove(args.get(i))) {
                removed++;
            }
        }
        if (e.zsetVal.scores.isEmpty()) {
            db.remove(k);
        }
        if (removed > 0) {
            recordAof(args);
        }
        return RespValue.num(removed);
    }

    private RespValue handleZrange(List<String> args) {
        if (args.size() < 4 || args.size() > 5) {
            return arityErr("zrange");
        }
        boolean withScores = args.size() == 5 && "WITHSCORES".equalsIgnoreCase(args.get(4));
        if (args.size() == 5 && !withScores) {
            return RespValue.err("ERR syntax error");
        }
        Entry e = getLiveEntry(args.get(1));
        if (e == null) {
            return new RespValue.ArrayReply(List.of());
        }
        if (e.type != ValueType.ZSET) {
            return RespValue.err(WRONGTYPE);
        }
        int start;
        int stop;
        try {
            start = Integer.parseInt(args.get(2));
            stop = Integer.parseInt(args.get(3));
        } catch (NumberFormatException ex) {
            return RespValue.err("ERR value is not an integer or out of range");
        }
        List<ZEntry> list = new ArrayList<>(e.zsetVal.ordered);
        int size = list.size();
        if (start < 0) {
            start = size + start;
        }
        if (stop < 0) {
            stop = size + stop;
        }
        start = Math.max(0, start);
        if (start >= size || stop < start) {
            return new RespValue.ArrayReply(List.of());
        }
        stop = Math.min(size - 1, stop);
        List<RespValue> out = new ArrayList<>();
        for (int i = start; i <= stop; i++) {
            ZEntry ze = list.get(i);
            out.add(RespValue.bulk(ze.member()));
            if (withScores) {
                out.add(RespValue.bulk(formatScore(ze.score())));
            }
        }
        return new RespValue.ArrayReply(out);
    }

    private RespValue handleInfo(ClientContext ctx) {
        purgeExpiredSweep();
        String txt = "# Server\r\n"
                + "server:db-redis\r\n"
                + "java_target:25\r\n"
                + "resp_proto:" + ctx.protoVersion + "\r\n"
                + "# Stats\r\n"
                + "total_commands_processed:" + commandsProcessed + "\r\n"
                + "expired_keys:" + expiredKeys + "\r\n"
                + "aof_bytes:" + inMemoryAof.size() + "\r\n"
                + "# Keyspace\r\n"
                + "db0:keys=" + db.size();
        return RespValue.bulk(txt);
    }

    private Entry getLiveEntry(String key) {
        Entry e = db.get(key);
        if (e == null) {
            return null;
        }
        if (e.expireAtMs > 0 && clockMs.getAsLong() >= e.expireAtMs) {
            db.remove(key);
            expiredKeys++;
            return null;
        }
        return e;
    }

    public synchronized int purgeExpiredSweep() {
        long now = clockMs.getAsLong();
        List<String> dead = null;
        for (var kv : db.entrySet()) {
            long exp = kv.getValue().expireAtMs;
            if (exp > 0 && now >= exp) {
                if (dead == null) {
                    dead = new ArrayList<>();
                }
                dead.add(kv.getKey());
            }
        }
        if (dead == null) {
            return 0;
        }
        for (String k : dead) {
            db.remove(k);
            expiredKeys++;
        }
        return dead.size();
    }

    private void recordAof(List<String> cmd) {
        if (replaying) {
            return;
        }
        // Handle internal PEXPIREAT replay command as well
        byte[] frame = RespCodec.encodeCommand(cmd);
        inMemoryAof.write(frame, 0, frame.length);
        if (aofSink != null) {
            aofSink.accept(frame);
        }
    }

    private static String formatScore(double d) {
        long asLong = (long) d;
        if ((double) asLong == d) {
            return Long.toString(asLong);
        }
        return Double.toString(d);
    }

    private static long parsePositiveLong(String s) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException ex) {
            return -1L;
        }
    }

    private static boolean checkExact(List<String> args, int n) {
        return args.size() == n;
    }

    private static RespValue arityErr(String cmd) {
        return RespValue.err("ERR wrong number of arguments for '" + cmd.toLowerCase(Locale.ROOT) + "' command");
    }
}
