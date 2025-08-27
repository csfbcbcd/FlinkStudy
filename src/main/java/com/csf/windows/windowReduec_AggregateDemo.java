package com.csf.windows;

import com.csf.bean.WaterSensor;
import com.csf.functions.watersensorMapFuncation;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.WindowedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

public class windowReduec_AggregateDemo {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        SingleOutputStreamOperator<WaterSensor> sensorDS  = env.socketTextStream("localhost", 9090)
                .map(new watersensorMapFuncation());
        KeyedStream<WaterSensor, String> sensorKB = sensorDS.keyBy(sensor -> sensor.getId());
        //窗口分配器
        WindowedStream<WaterSensor, String, TimeWindow> sensorWS = sensorKB.window(TumblingProcessingTimeWindows.of(Time.seconds(20)));
        //增量聚合函数：reduce
        /**
         * 窗口的reduce函数：
         * 1、相同key的第一条数据来的时候，不会调用reduce
         * 2、增量聚合：来一条数据计算一次，但是不会输出，只有窗口时间到了才会输出计算结果
         * 3、reduce函数输入和输出的类型必须一样
         */
//        SingleOutputStreamOperator<WaterSensor> reduce = sensorWS.reduce(new ReduceFunction<WaterSensor>() {
//            @Override
//            public WaterSensor reduce(WaterSensor value1, WaterSensor value2) throws Exception {
//                System.out.println("reduce方法调用:value1="+value1 + "value2："+value2 );
//                return new WaterSensor(value1.getId(), value2.getTs(), value1.getVc() + value2.getVc());
//            }
//        });

        /**
         * 窗口函数：增量聚合 aggregate
         * 1、本窗口的第一条数据来了之后创建窗口、累加器
         * 2、增量聚合：来一条数据计算一条，调用一次add方法
         * 3、通过定义累加器的类型，输入数据的类型和输出数据的类型可以不一样
         *
         * AggregateFunction：
         * 第一个参数类型：数据输入的类型
         * 第二个参数类型：累加器的类型，用于存储中间计算结果的类型
         * 第三个参数类型：返回的类型
         *
         */
        SingleOutputStreamOperator<String> aggregate = sensorWS.aggregate(new AggregateFunction<WaterSensor, Integer, String>() {

            @Override
            public Integer createAccumulator() {
                System.out.println("创建累加器");
                return 0; //初始化累加器
            }

            /**
             * 计算逻辑
             * @param value The value to add
             * @param accumulator The accumulator to add the value to
             * @return
             */
            @Override
            public Integer add(WaterSensor value, Integer accumulator) {
                System.out.println("调用add方法");
                System.out.println("value:"+value);
                return accumulator + value.getVc();
            }

            /**
             * 获取最终结果输出
             * @param accumulator The accumulator of the aggregation
             * @return
             */
            @Override
            public String getResult(Integer accumulator) {
                System.out.println("调用获取结果的方法");
                return accumulator.toString();
            }

            /**
             * 会话窗口才会用到
             * @param a An accumulator to merge
             * @param b Another accumulator to merge
             * @return
             */
            @Override
            public Integer merge(Integer a, Integer b) {
                return 0;
            }
        });
        aggregate.print();

        env.execute();
    }
}
