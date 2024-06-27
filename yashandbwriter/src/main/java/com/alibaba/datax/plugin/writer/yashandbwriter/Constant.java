package com.alibaba.datax.plugin.writer.yashandbwriter;

import org.apache.commons.lang3.StringUtils;

/**
 * 常量
 */
public final class Constant {
    public static final boolean IS_BATCH_ERROR = Boolean.TRUE;
    public static final int DEFAULT_BATCHES_PER_TXN_VAL = 1;
    public static final int DEFAULT_BINDER_THREAD_NUM_VAL = 3;
    public final static String BATCHES_PER_TXN = "batchesPerTxn";
    public static final String BINDER_THREAD_NUM = "parallel.binder";
    public static final long TIMEOUT = 10;
    public static final int TIMEOUT_BATCH = 100;

    public final static class WriteMode {
        public static final String INSERT = "insert";
        public static final String UPDATE = "update";
        public static final String BULK_INSERT = "bulkinsert";
        public static final String BULK_UPSERT = "bulkupsert";

        public static boolean isValid(String writeMode) {
            if (StringUtils.isBlank(writeMode)) {
                return false;
            } else
                return writeMode.equalsIgnoreCase(INSERT) ||
                        writeMode.equalsIgnoreCase(UPDATE) ||
                        writeMode.equalsIgnoreCase(BULK_INSERT) ||
                        writeMode.equalsIgnoreCase(BULK_UPSERT);
        }
    }
}
