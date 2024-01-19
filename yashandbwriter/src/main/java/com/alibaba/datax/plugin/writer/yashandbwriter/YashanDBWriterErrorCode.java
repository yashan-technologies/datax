package com.alibaba.datax.plugin.writer.yashandbwriter;


import com.alibaba.datax.common.spi.ErrorCode;

public enum YashanDBWriterErrorCode implements ErrorCode {
    PSTMT_INIT_FAILED("YashanDBWriter-00", "PreparedStatement 初始化失败"),
    SUB_THREAD_ERR("YashanDBWriter-01", "子线程异常退出"),
    DETECT_DEPLOY_ARCH_FAILED("YashanDBWriter-02", "数据库部署形态（是否为分布式）感知失败"),
    DETECT_DIST_TABLE_TYPE_FAILED("YashanDBWriter-03", "分布表类型（partition/distribute）感知失败"),
    ILLEGAL_PARAMETER_ERR("YashanDBWriter-04", "参数值非法"),
    ;

    private final String code;
    private final String describe;

    private YashanDBWriterErrorCode(String code, String describe) {
        this.code = code;
        this.describe = describe;
    }

    @Override
    public String getCode() {
        return this.code;
    }

    @Override
    public String getDescription() {
        return this.describe;
    }

    @Override
    public String toString() {
        return String.format("Code:[%s], Describe:[%s]. ", this.code,
                this.describe);
    }
}
