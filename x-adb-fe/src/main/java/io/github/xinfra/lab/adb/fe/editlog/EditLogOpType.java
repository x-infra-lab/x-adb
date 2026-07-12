package io.github.xinfra.lab.adb.fe.editlog;

public enum EditLogOpType {
    OP_CREATE_DB,
    OP_DROP_DB,
    OP_CREATE_TABLE,
    OP_DROP_TABLE,
    OP_ADD_BACKEND,
    OP_UPDATE_BACKEND,
    OP_COMMIT_TXN,
    OP_PUBLISH_VERSION,
    OP_TIMESTAMP,
    OP_CREATE_COLOCATE_GROUP,
    OP_UPDATE_STATISTICS,
    OP_ADD_PARTITION,
    OP_DROP_PARTITION,
    OP_CREATE_MV,
    OP_DROP_MV;

    private static final EditLogOpType[] VALUES = values();

    public static EditLogOpType fromOrdinal(int ordinal) {
        if (ordinal < 0 || ordinal >= VALUES.length) {
            throw new IllegalArgumentException("Unknown EditLogOpType ordinal: " + ordinal);
        }
        return VALUES[ordinal];
    }
}
