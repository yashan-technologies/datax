package com.alibaba.datax.plugin.rdbms;

// 支持yashandb特定的数据类型，评估可以放到插件里面
public interface YasTypes {
    int SMALLINT = 5;
    int INTEGER = 4;
    int NUMERIC = 2;
    int CHAR = 1;
    int VARCHAR = 12;
    int YM_INTERVAL = 3001;
    int DS_INTERVAL = 3002;
    int JSON = 3009;
}
