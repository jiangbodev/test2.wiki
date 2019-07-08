## 大数据处理
###  Hadoop MapReduce
Hadoop 是一个Master-Worker架构的分布式数据存储和分析的框架，底层通过HDFS分布式存储，然后一般通过YARN资源管理和调用，顶层可以使用MapReduce 框架来具体分析数据。

MapReduce需要应用提供一个Map函数，一个Reduce函数，提交Job。

Map函数会从HDFS中获取元数据，分片在不同Worker节点分布处理，形成中间过程文件，存储在HDFS中。Reduce函数则会在Worker节点中把这些中间过程文件合并，归约，最后形成最终结果，存储起来。

### Spark

Spark类似于MapReduce（使用transformation和action API）, 但是主要区别是在于
1. 内存读取，存储数据，速度更快
2. 独有的RDD数据模型， 所谓弹性分布式数据集，弹性在于
     * 一般在内存中，也可以persistent到文件系统
     * 提供了容错性，可以自动从节点失败中恢复过来，重新从源数据来源恢复
3. 提供了Spark SQL查询语言

Spark可以不依赖Hadoop独立运行，也可以利用其HDFS以及YARN进行文件存储和资源调度。

Spark中，对于批处理我们有RDD, 对于流式，我们有DStream，不过内部实际还是RDD， 属于microbatch

### Flink
Flink类似于Spark, 但是它既可用于批处理，又可用于真正的毫秒级的流处理。**注意，最新版的Spark降低了伪流处理的时间分片，也能做到毫秒级了**

对于流式实时计算，Flink是一行一行处理，而Spark是基于数据片集合（RDD）进行小批量处理，所以Spark在流式处理方面，不可避免增加一些延时。Flink的流式计算跟Storm性能差不多，支持毫秒级计算，而Spark则只能支持秒级计算。

Spark把streaming看成是更快的批处理，而Flink把批处理看成streaming的special case

在Flink中，对于批处理有DataSet，对于流式我们有DataStreams。

和Spark一样
* 计算的资源调度都支持YARN的方式
* 数据存取都支持HDFS、HBase等数据源

自己的特点：
* 迭代处理， delta-iterations，这是Flink特有的，在迭代中可以显著减少计算
* 内部状态管理，checkpoint 持久化
* 

### Kafka Stream
- Kafka Stream是Apache Kafka从0.10版本引入的一个新Feature。它是提供了对存储于Kafka内的数据进行流式处理和分析的功能
- Spark Streaming/Flink 使用复杂，需要将业务逻辑迁移到完备的**框架**。还需要给框架预留集群资源
- Kafka Stream定位是轻量级的流计算**类库**，所有功能放在Lib中实现，实现的程序不依赖单独执行环境，可以用K8S，Yarn等独立调度执行，可以在单集成、单线程、多线程进行支持，编程模型相对简单，适合于“Kafka -> Kafka”场景，输出数据到 Kafka 中；并且由于Consumer Rebalance 机制，Kafka Stream可以在线动态调整并行度。
- Kafka Steam 主要包括 **KTable** 和 **KStream** 两个核心概念， 具体参见 https://blog.csdn.net/Habren/article/details/78641794


### 批处理和流处理

根据数据处理的时效性，大数据处理系统可分为批式(batch)大数据和流式(streaming)大数据两类。其中，批式大数据又被称为历史大数据，流式大数据又被称为实时大数据。

* 一般流式计算会与批量计算相比较。在流式计算模型中，输入是持续的，可以认为在时间上是无界的，也就意味着，永远拿不到全量数据去做计算。同时，计算结果是持续输出的，也即计算结果在时间上也是无界的
* MapReduce 和 Spark 都属于 数据批处理
* Spark Streaming 是核心Spark API的一个扩展，它并不会像Storm那样一次一个地处理数据流，而是在处理前按时间间隔(**秒级**)预先将其切分为一段一段的批处理作业，是一种底层是批处理的流式处理。

数据传递形式分为三大类：

1.  最多一次（At-most-once）：消息可能会丢失，这通常是最不理想的结果。
2.  最少一次（At-least-once）：消息可能会再次发送（没有丢失的情况，但是会产生冗余）
3.  恰好一次（Exactly-once）：每条消息都被发送过一次且仅仅一次（没有丢失，没有冗余）。这是最佳情况，尽管很难保证在所有用例中都实现。(Kafka Streaming 声称支持)