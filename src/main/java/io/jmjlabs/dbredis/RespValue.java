package io.jmjlabs.dbredis;

import java.util.List;

public sealed interface RespValue permits
        RespValue.SimpleString,
        RespValue.ErrorReply,
        RespValue.IntegerReply,
        RespValue.BulkString,
        RespValue.NullReply,
        RespValue.ArrayReply,
        RespValue.MapReply {

    record SimpleString(String value) implements RespValue {}

    record ErrorReply(String message) implements RespValue {}

    record IntegerReply(long value) implements RespValue {}

    record BulkString(String value) implements RespValue {}

    record NullReply() implements RespValue {
        public static final NullReply INSTANCE = new NullReply();
    }

    record ArrayReply(List<RespValue> elements) implements RespValue {}

    record MapEntry(RespValue key, RespValue value) {}

    record MapReply(List<MapEntry> entries) implements RespValue {}

    static RespValue ok() {
        return new SimpleString("OK");
    }

    static RespValue err(String msg) {
        return new ErrorReply(msg);
    }

    static RespValue num(long n) {
        return new IntegerReply(n);
    }

    static RespValue bulk(String s) {
        return s == null ? NullReply.INSTANCE : new BulkString(s);
    }
}
