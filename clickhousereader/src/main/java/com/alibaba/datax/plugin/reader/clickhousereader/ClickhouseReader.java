package com.alibaba.datax.plugin.reader.clickhousereader;

/**
 * @author yangmeng
 * @date 2023/6/2 18:39
 */


import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import java.util.List;

public class ClickhouseReader extends Reader {
    private static final DataBaseType DATABASE_TYPE;

    public ClickhouseReader() {
    }

    static {
        DATABASE_TYPE = DataBaseType.ClickHouse;
    }

    public static class Task extends Reader.Task {
        private Configuration readerSliceConfig;
        private CommonRdbmsReader.Task commonRdbmsReaderTask;

        public Task() {
        }

        public void init() {
            this.readerSliceConfig = super.getPluginJobConf();
            this.commonRdbmsReaderTask = new SubCommonClickhouseReader.Task(ClickhouseReader.DATABASE_TYPE, super.getTaskGroupId(), super.getTaskId());
            this.commonRdbmsReaderTask.init(this.readerSliceConfig);
        }

        public void startRead(RecordSender recordSender) {
            int fetchSize = this.readerSliceConfig.getInt("fetchSize");
            this.commonRdbmsReaderTask.startRead(this.readerSliceConfig, recordSender, super.getTaskPluginCollector(), fetchSize);
        }

        public void post() {
            this.commonRdbmsReaderTask.post(this.readerSliceConfig);
        }

        public void destroy() {
            this.commonRdbmsReaderTask.destroy(this.readerSliceConfig);
        }
    }

    public static class Job extends Reader.Job {
        private Configuration originalConfig;
        private CommonRdbmsReader.Job commonRdbmsReaderJob;

        public Job() {
        }

        public void init() {
            this.originalConfig = super.getPluginJobConf();
            int fetchSize = this.originalConfig.getInt("fetchSize", 1000);
            if (fetchSize < 1) {
                throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE, String.format("您配置的fetchSize有误，根据DataX的设计，fetchSize : [%d] 设置值不能小于 1.", fetchSize));
            } else {
                this.originalConfig.set("fetchSize", fetchSize);
                this.commonRdbmsReaderJob = new SubCommonClickhouseReader.Job(ClickhouseReader.DATABASE_TYPE);
                this.commonRdbmsReaderJob.init(this.originalConfig);
            }
        }

        public List<Configuration> split(int adviceNumber) {
            return this.commonRdbmsReaderJob.split(this.originalConfig, adviceNumber);
        }

        public void post() {
            this.commonRdbmsReaderJob.post(this.originalConfig);
        }

        public void destroy() {
            this.commonRdbmsReaderJob.destroy(this.originalConfig);
        }
    }
}
