package com.virtualpairprogrammers;

import org.apache.log4j.Level;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.util.ArrayList;
import java.util.List;

import org.apache.log4j.Logger;

public class Main {

    public static void main(String[] args){

        List<Double> inputData = new ArrayList<>();
        inputData.add(99.2);
        inputData.add(99.5);
        inputData.add(99.7);
        inputData.add(99.8);
        inputData.add(99.9);
        inputData.add(69.2);
        inputData.add(79.5);
        inputData.add(90.7);
        inputData.add(324.8);
        inputData.add(345.9);

        Logger.getLogger("org.apache").setLevel(Level.WARN);

        //RDD datasets
        SparkConf conf = new SparkConf().setAppName("startingSpark").setMaster("local[*]"); //local[*] means use all cores on the local machine
        JavaSparkContext sc = new JavaSparkContext(conf); //create a Java version of the SparkContext - the main entry point for Spark functionality
        JavaRDD<Double> myRDD = sc.parallelize(inputData); // this allows us to create an RDD from a Java collection - the parallelize method is a "factory method" for creating RDDs

        Double result = myRDD.reduce((v1,v2) -> v1+v2);
        System.out.println(result);

        List<Integer> inputData1 = new ArrayList<>();
        inputData1.add(81);
        inputData1.add(121);
        inputData1.add(625);
        inputData1.add(14400);
        inputData1.add(100);
        inputData1.add(64);
        inputData1.add(43);

        JavaRDD<Integer> myRDD1 = sc.parallelize(inputData1);
        JavaRDD<Double> result1 = myRDD1.map((v -> new IntegerSqaured(v)));


//        IntegerSqaured i = new IntegerSqaured(9);


        result1.collect().forEach(System.out::println);

        System.out.println(myRDD1.count());

        //count using map and reduce

        JavaRDD<Integer> single = myRDD1.map(v->1);
        Integer c = single.reduce((a,b)->a+b);
        System.out.println(c);

        //Tuples in Scala
        //Java doesn't have tuples, but we can use the Tuple2 class from the Scala library to achieve a similar result.


        sc.close();
    }
}
