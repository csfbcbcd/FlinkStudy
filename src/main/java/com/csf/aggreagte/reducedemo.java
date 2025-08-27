package com.csf.aggreagte;

import com.csf.bean.WaterSensor;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * keyby:将相同的key分到一组，是分区内分组，一个分区内可以有多个组
 * 只有经过keyby之后的KeyedStream类型的数据才能进行聚合，sum,min,max等
 *
 */
public class reducedemo {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStreamSource<WaterSensor> stream = env.fromElements(
                new WaterSensor("s1", 1L, 1),
                new WaterSensor("s1", 11L, 11),
                new WaterSensor("s2", 2L, 2),
                new WaterSensor("s2", 22L, 22),
                new WaterSensor("s3", 3L, 3)
        );
        KeyedStream<WaterSensor, String> keyedStream = stream.keyBy(new KeySelector<WaterSensor, String>() {
            @Override
            public String getKey(WaterSensor waterSensor) throws Exception {
                return waterSensor.id;
            }
        });
        /**
         * reduce:keyby之后调用
         * 输入类型=输出类型
         * 每个key的第一条数据来的时候，不会进入reduce，存起来，直接输出
         * reduce的两个参数：
         *     value1:之前计算的结果，存状态
         *     value2：现在来的数据
         */
        SingleOutputStreamOperator<WaterSensor> reduce = keyedStream.reduce(new ReduceFunction<WaterSensor>() {
            @Override
            public WaterSensor reduce(WaterSensor t1, WaterSensor t2) throws Exception {
//                进来的数据类型是WaterSensor，所以返回的也要是WaterSensor
                System.out.println("t1的值：" + t1);
                System.out.println("t2的值：" + t2);
                return new WaterSensor(t1.id, t2.ts, t1.vc + t2.vc);
            }
        });
        reduce.print();
        env.execute();
    }
}
