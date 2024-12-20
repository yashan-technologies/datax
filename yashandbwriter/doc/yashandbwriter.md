# YashanDBWriter插件文档


---


## 1 快速介绍

YashanDBWriter 插件是 YashanDB 数据库的通用型 Writer 插件，实现了写入数据到 YashanDB 单机部署、集群部署或分布式部署下主库的目的表的功能。在底层实现上， YashanDBWriter 通过 JDBC 连接远程 YashanDB 数据库，并执行相应的 insert into ... 或者 ( replace into ...) 的 sql 语句将数据写入 YashanDB，内部会分批次提交入库。

YashanDBWriter 面向ETL开发工程师，他们使用 YashanDBWriter 从数仓导入数据到 YashanDB。同时 YashanDBWriter 亦可以作为数据迁移工具为DBA等用户提供服务。

## 2. 工作流程

![YashanDBWriter-flowchart.png](YashanDBWriter-flowchart.png)

将读取线程(主线程 Main)、数据绑定线程 Binder 和写入线程 Writer 解耦，并开放 Binder 线程数的配置。

## 3 实现原理

YashanDBWriter 通过 DataX 框架获取 Reader 生成的协议数据，根据你配置的 `writeMode` 生成


* `INSERT INTO ...`(当主键/唯一性索引冲突时会写不进去冲突的行)

**或者**

* `INSERT ON DUPLICATE KEY UPDATE ...`(没有遇到主键/唯一性索引冲突时，与 insert into 行为一致，冲突时会更新原有行的指定字段) 的语句写入数据到 YashanDB。出于性能考虑，采用了 `PreparedStatement + Batch`

**或者**

* `INSERT /*+BULKLOAD*/ INTO ...`(导入为稳态数据，具有插入能力，适合对LSC表的大批量数据写入)

**或者**

* `INSERT /*+BULKLOAD DEDUPLICATE*/ INTO ...`(导入为稳态数据，具有去重能力，适合对LSC表的大批量数据写入)。

<br />

注意：目的表所在数据库必须是主库才能写入数据；整个任务需要具备的最小权限如下表：

| 表或视图                     | 权限     |
|--------------------------|--------|
| 目标表                      | insert |
| SYS.DBA_DIST_KEY_COLUMNS | select |
| SYS.DBA_DIST_KEY_COLUMNS | select |
| V$NODE                   | select |
| SYS.ROUTE$               | select |

    是否需要其他权限，取决于你任务配置中在 preSql 和 postSql 中指定的语句。

## 4 功能说明

### 4.1 配置样例

* 这里使用一份从内存产生到 YashanDB 导入的数据。

```json
{
    "job": {
        "setting": {
            "speed": {
                "channel": 1
            }
        },
        "content": [
            {
                 "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column" : [
                            {
                                "value": 19880808,
                                "type": "long"
                            },
                            {
                                "value": "YashanDB",
                                "type": "string"
                            }
                        ],
                        "sliceRecordCount": 1000
                    }
                },
                "writer": {
                    "name": "yashandbwriter",
                    "parameter": {
                        "writeMode": "insert",
                        "batchesPerTxn": 1,
                        "username": "sys",
                        "password": "yasdb_123",
                        "column": [
                            "ID",
                            "NAME"
                        ],
                      "parallel": {
                          "binder": 2
                      },
                        "preSql": [
                            "DELETE FROM DATAX.TEST"
                        ],
                        "connection": [
                            {
                                "jdbcUrl": "jdbc:yasdb://127.0.0.1:1688/sys",
                                "table": [
                                    "DATAX.TEST"
                                ]
                            }
                        ]
                    }
                }
            }
        ]
    }
}

```


### 4.2 参数说明

* **jdbcUrl**

    * 描述：目的数据库的 JDBC 连接信息 ,jdbcUrl必须包含在connection配置单元中。

               注意：1、在一个数据库上只能配置一个值。这与 YashanDBReader 支持多个备库探测不同，因为此处不支持同一个数据库存在多个主库的情况(双主导入数据情况)
                    2、jdbcUrl按照YashanDB官方规范，并可以填写连接附加参数信息。具体请参看 YashanDB官方文档或者咨询对应 DBA。

 	* 必选：是 <br />

	* 默认值：无 <br />

* **username**

    * 描述：目的数据库的用户名 <br />

    * 必选：是 <br />

    * 默认值：无 <br />

* **password**

    * 描述：目的数据库的密码 <br />

    * 必选：是 <br />

    * 默认值：无 <br />

* **table**

    * 描述：目的表的表名称，格式如[SYS.EXAMPLE]。支持写入一个或者多个表。当配置为多张表时，必须确保所有表结构保持一致。**请注意区分大小写**

               注意：table 和 jdbcUrl 必须包含在 connection 配置单元中

    * 必选：是 <br />

    * 默认值：无 <br />

* **column**

    * 描述：目的表需要写入数据的字段,字段之间用英文逗号分隔。例如: "column": ["id","name","age"]。如果要依次写入全部列，使用`*`表示, 例如: `"column": ["*"]`。配置column时，列名大小写请与数据库内保持一致

      	**column配置项必须指定，不能留空！**

               注意：1、我们强烈不推荐你这样配置，因为当你目的表字段个数、类型等有改动时，你的任务可能运行不正确或者失败
                    2、column 不能配置任何常量值

    * 必选：是 <br />

    * 默认值：否 <br />

* **preSql**

    * 描述：写入数据到目的表前，会先执行这里的标准语句。如果 Sql 中有你需要操作到的表名称，请使用 `@table` 表示，这样在实际执行 Sql 语句时，会对变量按照实际表名称进行替换。比如你的任务是要写入到目的端的100个同构分表(表名称为:datax_00,datax01, ... datax_98,datax_99)，并且你希望导入数据前，先对表中数据进行删除操作，那么你可以这样配置：`"preSql":["delete from 表名"]`，效果是：在执行到每个表写入数据前，会先执行对应的 delete from 对应表名称 <br />

    * 必选：否 <br />

    * 默认值：无 <br />

* **postSql**

    * 描述：写入数据到目的表后，会执行这里的标准语句。（原理同 preSql ） <br />

    * 必选：否 <br />

    * 默认值：无 <br />

* **writeMode**

    * 描述：控制写入数据到目标表采用的语句，其中：
      * insert: `INSERT INTO`
      * update: `INSERT ON DUPLICATE KEY UPDATE`
      * bulkinsert: `INSERT /*+BULKLOAD*/ INTO`
      * bulkupsert: `INSERT /*+BULKLOAD DEDUPLICATE*/ INTO`

    * bulkinsert 和 bulkupsert 仅支持LSC表。<br />

    * 必选：是 <br />

    * 所有选项：insert/update/bulkinsert/bulkupsert <br />

    * 默认值：insert <br />

* **batchSize**

    * 描述：一次性批量提交的记录数大小，该值可以极大减少DataX与YashanDB的网络交互次数，并提升整体吞吐量。但是该值设置过大可能会造成DataX运行进程OOM情况。<br />

    * 必选：否 <br />

    * 默认值：2048 <br />

* **session**

    * 描述：设置YashanDB连接时的session信息，格式示例如下：<br />

    ```
    "session":[
                "alter session set COMMIT_WAIT = wait",
                "alter session set COLUMNAR_BULK_SIZE = 2048"
    ]
    ```

    * 必选：否 <br />

    * 默认值：无 <br />

* **parallel.binder**

  * 描述：binder 线程的线程数，如果 Binder 线程成为瓶颈，可以适当调大此参数。<br />

  * 必选：否 <br />

  * 默认值：3 <br />

* **batchesPerTxn**

    * 描述：每个事务中的数据批数，导入为可变数据时，不建议调大此值；导入为稳态数据时，建议将此值调大至百级或千级。<br />

    * 必选：否 <br />

    * 默认值：1 <br />

* **useFastLoader**

    * 描述：是否使用fastLoader工具来进行数据写入，默认为false，即不使用fastLoader工具，如果设置为true,则原本的writeMode，batchSize，parallel.
      binder，batchesPerTxn 这些参数就不再生效。<br />

    * 必选：否 <br />

    * 默认值：false <br />

* **fastLoaderParam**

    * 描述：fastLoader的参数，只有useFastLoader设置为true时这些参数才会生效。配置示例： <br />

    ```
    "fastLoaderParam":{
        "mode":"BATCH",
        "readerCount":2,
        "senderCount":2,
        "sendCountAtOnce":10000,
        "commitCount":0,
        "maxWaitLineCount":0,
        "deduplicated":2
    }
    ```

    * 必选：否 <br />

    * 默认值：{}(空Object)。 <br />
  
    * 支持的所有子参数项说明如下：
  
| 子参数项             | 类型      | 默认值   | 说明                                                                                                                                                         |
|------------------|---------|-------|------------------------------------------------------------------------------------------------------------------------------------------------------------|
| mode             | String  | BATCH | fastLoader的插入模式，BATCH和BASIC两个取值                                                                                                                            |
| readerCount      | int     | 2     | 设置读取线程的个数，默认2个。                                                                                                                                            |
| senderCount      | int     | 2     | 执行发送数据的线程的个数。                                                                                                                                              |
| sendCountAtOnce  | int     | 10000 | 每次发送数据的行数。                                                                                                                                                 |
| commitCount      | int     | 0     | 设置发送多少行提交一次事务，默认为0即中途不提交，执行插入完以后提交。值为0且表类型为LSC时表示设置bulkLoad属性。                                                                                             |
| maxWaitLineCount | int     | 0     | 最大等待发送行数，值为0时表示不控制等待发送行数。                                                                                                                                  |
| deduplicated     | boolean | false | 设置是否允许重复数据，默认为false。若设置为true，出现重复数据时会执行update操作。<br/>使用deduplicated属性（设置为true）必须符合如下要求，否则报错：<br/>* mode为batch。<br/>* 待导入数据的表类型为LSC表。<br/>* commitCount为0。  |

### 4.3 类型转换

类似 YashanDBReader ，目前 YashanDBWriter 支持大部分 YashanDB 类型，但也存在部分个别类型没有支持的情况，请注意检查你的类型。

下面列出 YashanDBWriter 针对 YashanDB 类型转换列表:

#### 4.3.1 YashanDB单机列存表LSC

| DataX 内部类型 | YashanDB 单机 列存表LSC 数据类型                                                                                                                                                                                            |
|------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Long       | TINYINT, SMALLINT, INTEGER, INT, PLS_INTEGER, BIGINT                                                                                                                                                               |
| Double     | FLOAT, BINARY_FLOAT, REAL, DOUBLE, BINARY_DOUBLE, NUMBER, DECIMAL, NUMERIC                                                                                                                                         |
| String     | CHAR(SIZE[CHAR\|BYTE]), CHARACTER(SIZE[CHAR\|BYTE]), VARCHAR(SIZE[CHAR\|BYTE]), CHARACTER VARYING(SIZE[CHAR\|BYTE]), VARCHAR2(SIZE[CHAR\|BYTE]), CLOB, INTERVAL YEAR TO MONTH, INTERVAL DAY TO SECOND, JSON, ROWID |
| Date       | DATE, TIME, TIMESTAMP                                                                                                                                                                                              |
| Boolean    | BOOLEAN                                                                                                                                                                                                            |
| Bytes      | BLOB, RAW(SIZE)                                                                                                                                                                                                    |

请注意：
* `受数据库限制：JSON类型仅支持insert和bulkinsert，不支持update和bulkupsert`。

#### 4.3.2 YashanDB分布式列存表LSC

| DataX 内部类型 | YashanDB 单机 列存表LSC 数据类型                                                                                                                                                                                     |
|------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Long       | TINYINT, SMALLINT, INTEGER, INT, PLS_INTEGER, BIGINT                                                                                                                                                        |
| Double     | FLOAT, BINARY_FLOAT, REAL, DOUBLE, BINARY_DOUBLE, NUMBER, DECIMAL, NUMERIC                                                                                                                                  |
| String     | CHAR(SIZE[CHAR\|BYTE]), CHARACTER(SIZE[CHAR\|BYTE]), VARCHAR(SIZE[CHAR\|BYTE]), CHARACTER VARYING(SIZE[CHAR\|BYTE]), VARCHAR2(SIZE[CHAR\|BYTE]), CLOB, INTERVAL YEAR TO MONTH, INTERVAL DAY TO SECOND, JSON |
| Date       | DATE, TIME, TIMESTAMP                                                                                                                                                                                       |
| Boolean    | BOOLEAN                                                                                                                                                                                                     |
| Bytes      | BLOB, RAW(SIZE)                                                                                                                                                                                             |

请注意：
* `受数据库限制：JSON类型仅支持insert和bulkinsert，不支持update和bulkupsert`。

#### 4.3.3 YashanDB分布式列存表TAC

| DataX 内部类型 | YashanDB 单机 列存表LSC 数据类型                                                                                                                                                                                     |
|------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Long       | TINYINT, SMALLINT, INTEGER, INT, PLS_INTEGER, BIGINT                                                                                                                                                        |
| Double     | FLOAT, BINARY_FLOAT, REAL, DOUBLE, BINARY_DOUBLE, NUMBER, DECIMAL, NUMERIC                                                                                                                                  |
| String     | CHAR(SIZE[CHAR\|BYTE]), CHARACTER(SIZE[CHAR\|BYTE]), VARCHAR(SIZE[CHAR\|BYTE]), CHARACTER VARYING(SIZE[CHAR\|BYTE]), VARCHAR2(SIZE[CHAR\|BYTE]), CLOB, INTERVAL YEAR TO MONTH, INTERVAL DAY TO SECOND, JSON |
| Date       | DATE, TIME, TIMESTAMP                                                                                                                                                                                       |
| Boolean    | BOOLEAN                                                                                                                                                                                                     |
| Bytes      | BLOB, RAW(SIZE)                                                                                                                                                                                             |

## 5 性能报告

### 5.1 环境准备

### 5.2 测试报告


## 6 约束限制




## FAQ

***

**Q: YashanDBWriter 执行 postSql 语句报错，那么数据导入到目标数据库了吗?**

A: DataX 导入过程存在三块逻辑，pre 操作、导入操作、post 操作，其中任意一环报错，DataX 作业报错。由于 DataX 不能保证在同一个事务完成上述几个操作，因此有可能数据已经落入到目标端。

***

**Q: 按照上述说法，那么有部分脏数据导入数据库，如果影响到线上数据库怎么办?**

A: 目前有两种解法，第一种配置 pre 语句，该 sql 可以清理当天导入数据， DataX 每次导入时候可以把上次清理干净并导入完整数据。第二种，向临时表导入数据，完成后再 rename 到线上表。

***

**Q: 上面第二种方法可以避免对线上数据造成影响，那我具体怎样操作?**

A: 可以配置临时表导入

***

**Q: 日志中打印多个线程繁忙 `Xxx possibly busy.`，如何定位?**

A: 结合插件的流程图，最上游的繁忙线程就是真正繁忙的线程。比如综合这两条日志 `Detected Binder idle time 259 s, Reader possibly busy.` `Detected Reader idle time 252 s, Writer possibly busy.`，可以得出，繁忙线程是 Writer 。

***

**Q: 数据导入后发现boolean类型的null值变成了false,bit(1)的null值变成了0?**

A: 按datax的实现原理，数据从reader中取出来时，boolean和bit(1)用的是getBoolean接口，此时已经丢失了是否为null的信息，所以导入后null就变成了false和0。

**Q: 数据导入后发现空blob变成了null?**

A: 按datax的实现原理，blob写入时用的setBytes接口，该接口是不区分null和空数组的，都当成null来处理了，所以空blob导入后就变成了null。

