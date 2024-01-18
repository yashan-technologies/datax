package com.alibaba.datax.plugin.writer.yashandbwriter;

import org.apache.commons.lang3.StringUtils;

public class Constant {
    public static final boolean IS_BATCH_ERROR = true;
    public static final int BATCHES_PER_TXN = 1;
    public static final int BINDER_THREAD_NUM = 3;

    public static class WriteMode {
        public static final String INSERT = "insert";
        public static final String UPDATE = "update";
        public static final String BULK_INSERT = "bulkinsert";
        public static final String BULK_UPSERT = "bulkupsert";

        public static boolean isValid(String writeMode) {
            if(StringUtils.isBlank(writeMode)) {
                return false;
            } else
                return writeMode.equalsIgnoreCase(INSERT) ||
                    writeMode.equalsIgnoreCase(UPDATE) ||
                    writeMode.equalsIgnoreCase(BULK_INSERT) ||
                    writeMode.equalsIgnoreCase(BULK_UPSERT);
        }
    }
}
