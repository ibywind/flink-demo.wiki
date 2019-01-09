# 写在前面
本次分享
我们将一起了解下 flink 。
我对于这个 框架也是刚了解
所以有讲的不对的地方，不足的地方
请大家 多提宝贵意见！

- flink 是什么？
- 搭建过程
- 编程模型
- 对比spark


# Flink是什么 ？
## 架构方面

下面的内容 引自官网
> Apache Flink is a framework and distributed processing engine for stateful computations over _unbounded and bounded_ data streams. Flink has been designed to run in _all common cluster environments_, perform computations at _in-memory speed_ and at _any scale_.

他是一个框架

他是一个分布式计算引擎

对于 有界、无界的数据流 进行状态的计算

可以运行在现有的任意分布式资源调度之上 （FLink 可以运行在 本机 、 Yarn、k8s。）

以内存计算的速率去计算和分析任意规模的数据（阿里都在用它）

当然这是我对于 这段文字的理解。大家可以体会下 他原文需要表达的意思。

## 名词理解

### 有界、无界
![](https://flink.apache.org/img/bounded-unbounded.png)
首先 我们 解释下 `有界`、`无界`吧
这两个看起来 有点 玄而又玄 的 词
其实没啥可怕的，并且 在真实的世界中
数据 就是这样的
就在我说话的此时此刻，我们的服务器集群 就在产生新的数据
对于 任何一个计算框架来说
他都需要 在 有界 和 无界的数据之间做一个选择
比如 hadoop 他是 离线计算的框架。处理的是前一天的数据。
在比如说 jstorm 和 spark streaming ,他们这种 流计算框架 就可以计算 无界的数据
因为 无界的数据 就像 源源不断的水流一样。

而我们的Flink 可以处理 无界和有界的数据，这句话 我理解的就是，离线和实时 这哥们都行！学会一个搞定两个场景，
不错！

### 流
对于 Flink来讲，数据就是流
这个很好理解。
就好比 Java中的 IO 模块，早就有了对流的描述！
把数据封装成流，或者说把数据还原成流
其实就已经描述了 分布式的数据分片和汇聚、以及数据的无界

### 事件
这个其实和上面的讲到的流 是一起的
数据 对于FLINK 来讲其实就是 事件流

这也就映射了他的一些使用场景
比如 客户端 埋点 。
用于做实时实时数据分析。
比较常见的例子就是
你 点进去看一个商品，停留了多长时间。
有没有到 底部的 猜你喜欢等等。
这些 事件流 都会 汇聚到 FLINK。
然后FLINK会计算出，你可能会买的一些东西，并在 下一个界面给你 推荐出来！


# 搭建Flink
## Flink on linux local
本次我们搭建的是一个 linux 单机模式
Linux 我是基于vmware ，系统版本 centos 6.5 minimal

首先需要确保你已经 安装了 JDK8
然后你就需要到 FLINK官网 去下载一个 你需要测试的版本

![imagepng](http://blogimg.bywind.cn//file/2019/01/5c9a632771c447859dc751f8a2f4f20e_image.png) 

我这里选择的是 `Flink 1.6.3 with Hadoop® 2.6`
因为我目前的 Hadoop 版本是 2.6 。并且我本地需要测试 Yarn 的运行模式。大家可以根据自己的实际情况来！

安装 flink 很简单的，什么都不用配置的。也不用搞一些额外的依赖
下载完了之后 我们解压他
然后进入 看下他的目录结构
![imagepng](http://blogimg.bywind.cn//file/2019/01/83e07a84374948ddb2041e6820a9f5a7_image.png) 

直接 进去 运行 启动shell就好了

![imagepng](http://blogimg.bywind.cn//file/2019/01/8f7b44c582de440d82075ab0e9de2f31_image.png) 


Flink 启动之后 你可以JPS查看下他的JVM进程
同时他给我提供了一个 web控制台 控制台
我这里是 http://data01:8081
大概长这个样子
![](https://ci.apache.org/projects/flink/flink-docs-release-1.7/page/img/quickstart-setup/jobmanager-1.png)

同时 你可以去到 Flink的日志目录,查看他的一些日志信息。

```
$ tail log/flink-*-standalonesession-*.log
INFO ... - Rest endpoint listening at localhost:8081
INFO ... - http://localhost:8081 was granted leadership ...
INFO ... - Web frontend listening at http://localhost:8081.
INFO ... - Starting RPC endpoint for StandaloneResourceManager at akka://flink/user/resourcemanager .
INFO ... - Starting RPC endpoint for StandaloneDispatcher at akka://flink/user/dispatcher .
INFO ... - ResourceManager akka.tcp://flink@localhost:6123/user/resourcemanager was granted leadership ...
INFO ... - Starting the SlotManager.
INFO ... - Dispatcher akka.tcp://flink@localhost:6123/user/dispatcher was granted leadership ...
INFO ... - Recovering all persisted jobs.
INFO ... - Registering TaskManager ... under ... at the SlotManager.
```
## Flink控制台
很简洁的一个控制台界面
通过控制台的一些 展示
我们可以清楚的知道 当前 Flink 在跑的一些任务
整个集群的 硬件指标 网络指标 等等

![imagepng](http://blogimg.bywind.cn//file/2019/01/2397f41e889c42a6866a2ad87ae0cf8d_image.png) 

左侧的 菜单栏 见名知意。
我们主要讲解下 `Task Manager` 和 `Job Manager`
这里是一个 架构图
Flink在调度 和 执行 作业的时候 大概是这样的一个流程。

![imagepng](http://blogimg.bywind.cn//file/2019/01/330f687a67004d24bda8ddbad95e9180_image.png) 

Flink集群启动时，会启动一个JobManager进程、至少一个TaskManager进程。在Local模式下，会在同一个JVM内部启动一个JobManager进程和TaskManager进程。当Flink程序提交后，会创建一个Client来进行预处理，并转换为一个并行数据流，这是对应着一个Flink Job，从而可以被JobManager和TaskManager执行。在实现上，Flink基于Actor实现了JobManager和TaskManager，所以JobManager与TaskManager之间的信息交换，都是通过事件的方式来进行处理。

![imagepng](http://blogimg.bywind.cn//file/2019/01/bb6cd0eb0609486aa54a6a45cc7a6e31_image.png) 

akka 是一个 scala 实现的 类似 dubbo这样的 RPC框架，事件驱动的。
最近这个事件驱动设计 很多框架都采用了，比如说 springboot 里面的 webflux 
大家有兴趣可以研究下。


# Hello World
我们搭建了Flink之后，肯定要搞一个hello world 实战一下。

## nc wordcount
如果你的 服务器没有 nc
你可以使用 yum install nc 来安装他。这里不讲了
安装完nc以后我们 我们启动它。
![imagepng](http://blogimg.bywind.cn//file/2019/01/a60b4385082345fc8aadabb437bc404b_image.png) 

然后 我们去到 flink的 bin 目录 运行我们的 一个例子程序
![imagepng](http://blogimg.bywind.cn//file/2019/01/19941c51b81140f791534a7da580bde7_image.png) 
这个 程序 只要你不手动 关闭它，他会一直 这样运行下去。（处理无界的数据）

然后 我们来到控制台页面
可以看到我们的 计算结果！
![imagepng](http://blogimg.bywind.cn//file/2019/01/b08a28a8845b45e09449bae80e61845c_image.png) 
当然你也可以去到 日志文件中 查看
![imagepng](http://blogimg.bywind.cn//file/2019/01/7b45bfae279e499f808be39b2db94903_image.png) 

这个例子很简单，也是 官方的一个hello world
还有很多其他的 例子程序，大家可以 运行下 看下效果

## show me your code
接下来 我们演示本地运行下 Flink程序
我用的Idea 然后建立的是一个 JAVA Maven 项目
然后 我们 使用的是 scala 来 写这个例子
因为 毕竟 现在 scala 作为大数据 的 语言
是一个 趋势，你现在如果 躲着 这个 东西的话
其实你以后 还是需要 去了解的。
如何 在 IDEA中 建立一个 JAVA和 Scala 可以运行的项目
大家可以看我之前 IDEA 的 系列教程
里面有讲到！

```
package cn.bywind.bigdata

import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.time.Time


object Demo {

  def main(args: Array[String]) : Unit = {
    //设置连接的主机名和端口号
    var hostname: String = "data01"
    var port: Int = 6666
    // 获取执行环境
    val env: StreamExecutionEnvironment = StreamExecutionEnvironment.getExecutionEnvironment
    // 获取连接数据
    val text: DataStream[String] = env.socketTextStream(hostname, port, '\n')
    // 数据处理，每5秒计算打印一次
    val windowCounts = text
      .flatMap { w => w.split("\\s") }
      .map { w => WordWithCount(w, 1) }
      .keyBy("word")
      .timeWindow(Time.seconds(5)).reduce{(a,b)=> WordWithCount(a.word,(a.count+b.count))}
    // 用单个线程打印结果，而不是并行打印结果
    windowCounts.print().setParallelism(1)
    env.execute("Socket Window WordCount")
  }
  /** 记录的数据类型 */
  case class WordWithCount(word: String, count: Long)


}

```
![imagepng](http://blogimg.bywind.cn//file/2019/01/d7655e7592474f5ba49a05f076a748e1_image.png) 

我们启动我们的 scala程序
然后  我们在 服务器 任意 手动输入一些 文字 
然后 我们看到 程序控制台 输出了 统计的 结果

那么到这里 我们  简单的一个 例子程序 就 执行完毕了！


# 总结

本次课 对于 Flink的 概念 和 架构 做了一个简单的介绍
也是一个 抛砖引玉的过程吧
我希望大家 可以 通过这个 简单的 例子视频
对于 FLink 有一 个基本的了解
这样 我就是会很高兴的！
最后大家可以关注我的微信公众号！
有很多优质图文教程 和 视频 都在等着你哦
[!](http://blogimg.bywind.cn//file/2018/11/0b0b84a5e2ef494782e9ef96b33e39e3_mp.jpg)





