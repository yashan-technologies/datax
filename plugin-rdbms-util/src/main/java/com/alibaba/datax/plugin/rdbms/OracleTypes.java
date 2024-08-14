package com.alibaba.datax.plugin.rdbms;

// 支持oracle特定的数据类型，如果回合社区，需要删除
public interface OracleTypes {
    int SMALLINT = 5;
    int INTEGER = 4;
    int NUMERIC = 2;
    int CHAR = 1;
    int VARCHAR = 12;
    int INTERVALYM = -103;
    int INTERVALDS = -104;
    int BINARY_FLOAT = 100;
    int BINARY_DOUBLE = 101;
}

