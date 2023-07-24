package com.alibaba.datax.plugin.reader.yashanreader;

import com.alibaba.datax.common.spi.ErrorCode;

public enum YashanReaderErrorCode implements ErrorCode  {

    HINT_ERROR("Oraclereader-00", "您的 Hint 配置出错."),
    ;
    private final String code;
    private final String description;

    YashanReaderErrorCode(String code, String description) {
        this.code = code;
        this.description = description;
    }

    @Override
    public String getCode() {
        return null;
    }

    @Override
    public String getDescription() {
        return null;
    }

    @Override
    public String toString() {
        return "YashanReaderErrorCode{" +
                "code='" + code + '\'' +
                ", description='" + description + '\'' +
                '}';
    }
}
