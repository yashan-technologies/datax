package com.alibaba.datax.plugin.writer.yashandbwriter;


import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Key;

import java.util.List;

/**
 * YashanDB 写插件
 */
public class YashanDBWriter extends Writer {
    private static final DataBaseType DATABASE_TYPE = DataBaseType.YashanDB;

    public static class Job extends Writer.Job {
        private Configuration originalConfig = null;
        private CommonRdbmsWriter.Job commonRdbmsWriterJob;

        public void preCheck() {
            this.init();
            this.commonRdbmsWriterJob.writerPreCheck(this.originalConfig, DATABASE_TYPE);
        }

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();
            String writeMode = this.originalConfig.getString(Key.WRITE_MODE, "insert");
            this.originalConfig.set(Key.DISTRIBUTE_KEY, YashanDBDistributeKeyUtil.INSTANCE.getDistributeKeys(this.originalConfig));
            String s = writeMode.trim().toLowerCase();
            if (!Constant.WriteMode.isValid(s)) {
                throw DataXException
                        .asDataXException(
                                DBUtilErrorCode.CONF_ERROR,
                                String.format(
                                        "写入模式(writeMode)配置错误. 因为YashanDB不支持配置项 writeMode: %s, YashanDB只能使用insert/update/bulkinsert/bulkupsert sql 插入数据" +
                                                ". 请检查您的配置并作出修改",
                                        writeMode));
            }

            this.commonRdbmsWriterJob = new CommonRdbmsWriter.Job(
                    DATABASE_TYPE);
            this.commonRdbmsWriterJob.init(this.originalConfig);
        }

        @Override
        public void prepare() {
            this.commonRdbmsWriterJob.prepare(this.originalConfig);
        }

        @Override
        public List<Configuration> split(int mandatoryNumber) {
            return this.commonRdbmsWriterJob.split(this.originalConfig,
                    mandatoryNumber);
        }

        @Override
        public void post() {
            this.commonRdbmsWriterJob.post(this.originalConfig);
        }

        @Override
        public void destroy() {
            this.commonRdbmsWriterJob.destroy(this.originalConfig);
        }

    }

    public static class Task extends Writer.Task {
        private Configuration writerSliceConfig;
        private YashanRdbmsDBWriter.Task yashandbRdbmsWriterTask;

        @Override
        public void init() {
            this.writerSliceConfig = super.getPluginJobConf();
            this.yashandbRdbmsWriterTask = new YashanRdbmsDBWriter.Task(DATABASE_TYPE);
            this.yashandbRdbmsWriterTask.init(this.writerSliceConfig);
        }

        @Override
        public void prepare() {
            this.yashandbRdbmsWriterTask.prepare(this.writerSliceConfig);
        }

        public void startWrite(RecordReceiver recordReceiver) {
            this.yashandbRdbmsWriterTask.startWrite(recordReceiver,
                    this.writerSliceConfig, super.getTaskPluginCollector());
        }

        @Override
        public void post() {
            this.yashandbRdbmsWriterTask.post(this.writerSliceConfig);
        }

        @Override
        public void destroy() {
            this.yashandbRdbmsWriterTask.destroy(this.writerSliceConfig);
        }

    }

}
