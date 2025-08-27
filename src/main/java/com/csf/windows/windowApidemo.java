package com.csf.windows;

import com.csf.bean.WaterSensor;
import com.csf.functions.watersensorMapFuncation;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.WindowedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

public class windowApidemo {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        SingleOutputStreamOperator<WaterSensor> sensorDS  = env.socketTextStream("localhost", 9090)
                .map(new watersensorMapFuncation());
        KeyedStream<WaterSensor, String> sensorKB = sensorDS.keyBy(sensor -> sensor.getId());
        /**
         * TODO flink的窗口函数可以分为按键分区（keyed)和非按键分区(no-keyed)
         *
         *
         */

        // 1、指定窗口分配器：指定用哪一种窗口 ---时间 or 计数 ？滚动、滑动、会话
        // 1.1 数据没有经过keyby的窗口 ：窗口内所有数据进入同一个子任务，并行度只能为1
        //基于时间窗口
//        senorDS.windowAll(TumblingProcessingTimeWindows.of(Time.seconds(10))) //滚动窗口
//        senorDS.windowAll(SlidingProcessingTimeWindows.of(Time.seconds(10),Time.seconds(2))) //滑动窗口

        // 1.2 数据经过keyby的窗口 ： 每个key上定义一组窗口，各自独立的进行统计

        //基于时间窗口
//        sensorKB.window(TumblingProcessingTimeWindows.of(Time.milliseconds(10))) //滚动窗口
//        sensorKB.window(SlidingProcessingTimeWindows.of(Time.seconds(10), Time.seconds(2))) //滑动窗口
//        sensorKB.window(ProcessingTimeSessionWindows.withGap(Time.seconds(10))) //会话窗口
        //基于计数窗口
//        sensorKB.countWindow(5) //滚动窗口， 窗口大小=5个数据
//        sensorKB.countWindow(5,2) //计数窗口，窗口大小=5，步长=2
        
        // 2、指定窗口函数： 窗口内数据的计算逻辑
        WindowedStream<WaterSensor, String, TimeWindow> sensorWS = sensorKB.window(TumblingProcessingTimeWindows.of(Time.seconds(10)));
        //增量聚合：来一条数据处理一条，窗口触发的时候输出计算结果
        //        sensorWS
//                 .reduce()
//        .aggregate()
        //全量聚合：数据来了不计算，存起来，窗口触发时 计算并输出计算结果
//        sensorWS.process()

        env.execute();
    }
}
