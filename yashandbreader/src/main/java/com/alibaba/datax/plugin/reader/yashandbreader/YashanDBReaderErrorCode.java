package com.alibaba.datax.plugin.reader.yashandbreader;

import com.alibaba.datax.common.spi.ErrorCode;

public enum YashanDBReaderErrorCode implements ErrorCode {

    HINT_ERROR("YashanDBReader-00", "您的 Hint 配置出错."),
    ;
    private final String code;
    private final String description;

    YashanDBReaderErrorCode(String code, String description) {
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
        return "YashanDBReaderErrorCode{" +
                "code='" + code + '\'' +
                ", description='" + description + '\'' +
                '}';
    }
}
