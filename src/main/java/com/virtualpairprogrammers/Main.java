package com.virtualpairprogrammers;

import org.apache.log4j.Level;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.log4j.Logger;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;
//
//public class Main {
//    private static JavaPairRDD<Integer, Integer> setUpViewDataRDD(boolean testMode, JavaSparkContext sc) {
//
//        if(testMode){
//            List<Tuple2<Integer, Integer>> viewData = Arrays.asList(
//                    new Tuple2<>(1, 101),
//                    new Tuple2<>(1, 102),
//                    new Tuple2<>(2, 101),
//                    new Tuple2<>(3, 103),
//                    new  Tuple2<>(3, 104),
//                    new  Tuple2<>(4, 105),
//                    new  Tuple2<>(5, 106),
//                    new  Tuple2<>(5, 107),
//                    new  Tuple2<>(5, 108)
//            );
//            return sc.parallelizePairs(viewData);
//        }
//        // In production, you would read from a file or database instead of hardcoding the data
//        return sc.textFile("src/main/resources/viewing figures/views-*.csv")
//                .mapToPair(v->{
//                    String[] parts = v.split(",");
//                    return new Tuple2<>(Integer.parseInt(parts[0]), Integer.parseInt(parts[1]));
//                });
//    }
//
//    private static JavaPairRDD<Integer, String> setUpChapterDataRDD(boolean testMode, JavaSparkContext sc) {
//        if(testMode){
//            List<Tuple2<Integer, String>> chapterData = Arrays.asList(
//                    new Tuple2<>(101, "Introduction to Spark"),
//                    new Tuple2<>(102, "Spark RDDs"),
//                    new Tuple2<>(103, "Spark DataFrames"),
//                    new Tuple2<>(104, "Spark SQL"),
//                    new Tuple2<>(105, "Spark Streaming"),
//                    new Tuple2<>(106, "Spark MLlib"),
//                    new Tuple2<>(107, "Spark GraphX"),
//                    new Tuple2<>(108, "Spark Structured Streaming")
//            );
//            return sc.parallelizePairs(chapterData);
//        }
//        // In production, you would read from a file or database instead of hardcoding the data
//        return sc.textFile("src/main/resources/viewing figures/chapters.csv")
//                .mapToPair(v->{
//                    String[] parts = v.split(",");
//                    return new Tuple2<>(Integer.parseInt(parts[0]), parts[1]);
//                });
//    }
//
//    private static JavaPairRDD<Integer, String> setUpTitlesDataRDD(boolean testMode, JavaSparkContext sc) {
//        if(testMode){
//            List<Tuple2<Integer, String>> titlesData = Arrays.asList(
//                    new Tuple2<>(1, "Spark for Beginners"),
//                    new Tuple2<>(2, "Advanced Spark"),
//                    new Tuple2<>(3, "Spark in Production"),
//                    new Tuple2<>(4, "Spark Performance Tuning"),
//                    new Tuple2<>(5, "Spark on the Cloud")
//            );
//            return sc.parallelizePairs(titlesData);
//        }
//        // In production, you would read from a file or database instead of hardcoding the data
//        return sc.textFile("src/main/resources/viewing figures/titles.csv")
//                .mapToPair(v->{
//                    String[] parts = v.split(",");
//                    return new Tuple2<>(Integer.parseInt(parts[0]), parts[1]);
//                });
//    }
//
//    public static void main(String[] args){
//
//        List<Double> inputData = new ArrayList<>();
//        inputData.add(99.2);
//        inputData.add(99.5);
//        inputData.add(99.7);
//        inputData.add(99.8);
//        inputData.add(99.9);
//        inputData.add(69.2);
//        inputData.add(79.5);
//        inputData.add(90.7);
//        inputData.add(324.8);
//        inputData.add(345.9);
//
//        Logger.getLogger("org.apache").setLevel(Level.WARN);
//
//        //RDD datasets
//        SparkConf conf = new SparkConf().setAppName("startingSpark").setMaster("local[*]"); //local[*] means use all cores on the local machine
//        JavaSparkContext sc = new JavaSparkContext(conf); //create a Java version of the SparkContext - the main entry point for Spark functionality
//        JavaRDD<Double> myRDD = sc.parallelize(inputData); // this allows us to create an RDD from a Java collection - the parallelize method is a "factory method" for creating RDDs
//
//        Double result = myRDD.reduce((v1,v2) -> v1+v2);
//        System.out.println(result);
//
//        List<Integer> inputData1 = new ArrayList<>();
//        inputData1.add(81);
//        inputData1.add(121);
//        inputData1.add(625);
//        inputData1.add(14400);
//        inputData1.add(100);
//        inputData1.add(64);
//        inputData1.add(43);
//
//        JavaRDD<Integer> myRDD1 = sc.parallelize(inputData1);
////        JavaRDD<Double> result1 = myRDD1.map((v -> new IntegerSqaured(v)));
////
//
////        IntegerSqaured i = new IntegerSqaured(9);
//
//
////        result1.collect().forEach(System.out::println);
////
//        System.out.println(myRDD1.count());
//
//        //count using map and reduce
//
//        JavaRDD<Integer> single = myRDD1.map(v->1);
//        Integer c = single.reduce((a,b)->a+b);
//        System.out.println(c);
//
//        //Tuples in Scala
//        //Java doesn't have tuples, but we can use the Tuple2 class from the Scala library to achieve a similar result.
//
//        List<String> str = new ArrayList<>();
//        str.add("WARN: Tuesday 4 Sept 0405");
//        str.add("ERROR: Wednesday 5 Sept 0910");
//        str.add("FATAL: Thursday 6 Sept 1135");
//        str.add("ERROR: Friday 7 Sept 1745");
//        str.add("FATAL: Saturday 8 Sept 2210");
//        str.add("ERROR: Sunday 9 Sept 0630");
//        str.add("FATAL: Monday 10 Sept 1955");
//
//        JavaRDD<String> k = sc.parallelize(str);
//        //create a Tuple of string, string where the first string is the log level and the second string is the rest of the log message
//        JavaRDD<Tuple2<String, String>> logTuples = k.map(line -> {
//            String[] parts = line.split(":");
//            return new Tuple2<>(parts[0], parts[1].trim());
//        });
//        //Create a pair RDD <String,String> with key value pairs
//        // in spark the key can be repeated, just like multiset in cpp
//        logTuples.collect().forEach(System.out::println);
//
//        // we have k as the original RDD of strings,
//        // we want to create a new RDD of tuples where the first element is the log level and the second element is the rest of the log message
//
//        JavaPairRDD<String,String> ans = k.mapToPair(val -> {
//
//            String table[] = val.split(":");
//            String level = table[0];
//            String date = table[1];
//
//            return new Tuple2<String, String>(level, date.trim());
//        });
//        //Print before and after transformation
//
//        ans.collect().forEach(System.out::println);
//
//
//        //Pair RDD Iterables and group by Key
//        JavaPairRDD<String, Iterable<String>> groupedByKey = ans.groupByKey();
//        groupedByKey.collect().forEach(System.out::println);
//
//        //Reduce by key - we want to count the number of log messages for each log level
//        JavaPairRDD<String, Integer> countByKey = ans.mapValues(val -> 1
//        ).reduceByKey((a,b) -> a+b);
//        countByKey.collect().forEach(System.out::println);
//
//        //Fluent API - we can chain together multiple transformations and actions on an RDD without having to create intermediate variables for each step
//
//        List<String> str1 = new ArrayList<>();
//        str1.add("WARN: Tuesday 4 Sept 0405");
//        str1.add("ERROR: Wednesday 5 Sept 0910");
//        str1.add("FATAL: Thursday 6 Sept 1135");
//        str1.add("ERROR: Friday 7 Sept 1745");
//        str1.add("FATAL: Saturday 8 Sept 2210");
//        str1.add("ERROR: Sunday 9 Sept 0630");
//        str1.add("FATAL: Monday 10 Sept 1955");
//
//              sc.parallelize(str1)
//                .mapToPair(v-> new Tuple2<>(v.split(":")[0], 1))
//                      .reduceByKey((v1,v2) -> v1+v2)
//                      .map(v -> v._1 + " has " + v._2 + " messages")
//                        .collect()
//                                .forEach(System.out::println);
//
//    //Chapter 19 - Flatmaps and filtering
//        List<String> str2 = new ArrayList<>();
//        str2.add("WARN: Tuesday 4 Sept 0405");
//        str2.add("ERROR: Wednesday 5 Sept 0910");
//        str2.add("FATAL: Thursday 6 Sept 1135");
//        str2.add("ERROR: Friday 7 Sept 1745");
//        str2.add("                          ");
//        str2.add("FATAL: Saturday 8 Sept 2210");
//        str2.add("ERROR: Sunday 9 Sept 0630");
//        str2.add("FATAL: Monday 10 Sept 1955");
//
//        JavaRDD<String>  sentences = sc.parallelize(str2);
//
//        //flatMap is used to split each sentence into words and create a new RDD of words
//         JavaRDD<String> words = sentences.flatMap(v -> Arrays.asList(v.split(" ")).iterator());
//         words.collect().forEach(System.out::println);
//
//        //Chapter 20 - Filtering
//        //filter is used to filter out any empty strings from the words RDD
//        JavaRDD<String> nonEmptyWords = words.filter(v -> !v.trim().isEmpty());
//        nonEmptyWords.collect().forEach(System.out::println);
//        //Filter out single character words
//        JavaRDD<String> nonSingleCharWords = nonEmptyWords.filter(v -> v.trim().length() > 1);
//        nonSingleCharWords.collect().forEach(System.out::println);
//
//        //Chapter 21  - Reading from Disk
//
//
//        // JavaRDD<String> file1 = sc.textFile("hdfs://namenode:8020/user/data/subtitles/input.txt");
//        // // or using a default HDFS configured in core-site.xml:
//        // JavaRDD<String> file1 = sc.textFile("hdfs:///user/data/subtitles/input.txt");
//        // JavaRDD<String> file1 = sc.textFile("abfss://container@storageaccount.dfs.core.windows.net/path/input.txt");
//        // JavaRDD<String> file1 = sc.textFile("gs://bucket-name/path/to/input.txt");
//        // // Read ALL .txt files in a directory — Spark distributes the load
//        // JavaRDD<String> file1 = sc.textFile("hdfs:///user/data/subtitles/*.txt");
//        // // Read all files in a folder
//        // JavaRDD<String> file1 = sc.textFile("hdfs:///user/data/subtitles/");
//        // // Spark auto-decompresses .gz, .bz2, .snappy, etc.
//        // JavaRDD<String> file1 = sc.textFile("hdfs:///user/data/subtitles/input.txt.gz");
//        // String inputPath = System.getenv("INPUT_DATA_PATH");
//        // // e.g., "hdfs:///user/wmtlabs/data/subtitles/"
//        // JavaRDD<String> file1 = sc.textFile(inputPath);
//        // //This way the same JAR runs in dev → staging → prod without code changes.
//
//        JavaRDD<String> file1 = sc.textFile("src/main/resources/subtitles/input.txt");
//        //        file1.flatMap(v-> Arrays.asList(v.split(" ")).iterator())
//        //                .collect()
//        //                .forEach(System.out::println);
//
//
//
//        //Chapter 22/23 - Practical Requirements
//
//        JavaRDD<String> letters =file1.map(v -> v.replaceAll("[^a-zA-Z\\s]","").toLowerCase())
//                .filter(v -> !v.trim().isEmpty()) // filter out empty strings
//                .filter(Util::isNotBoring)
//                .filter(v->Arrays.asList(v.split(" ")).stream().anyMatch(word -> !Util.isBoring(word))) // filter out sentences where all words are boring
//                .filter(v -> v.trim().length() > 1); // filter out single character words
//
//
//        letters.collect().forEach(System.out::println);
//
//
////        List<String> results = file1.take(50);
////        results.forEach(System.out::println);
//        //Sort and Coles
//
//        //Chapter 33 - Joins
//        //Spark will combine the 2 RDDs based on the keys and
//        //create a new RDD of tuples where the first element is
//        //the key and the second element is a tuple of the values from both RDDs
//
//        //Chapter 38 - Big Data Assignment 1
//        boolean testMode = false;
//
//        //Exercise 2
//
//        // 10 points - >90 % of course
//        // 4 points - 50-90 % of course
//        // 2 points - 25-50 % of the course
//        // 0 points - <25 % of the course
//
//
//        //viewDataRDD
//        JavaPairRDD<Integer, Integer> viewDataRDD = setUpViewDataRDD(testMode, sc);
//        //chapterDataRDD
//        JavaPairRDD<Integer, String> chapterDataRDD = setUpChapterDataRDD(testMode, sc);
//        //titlesDataRDD
//        JavaPairRDD<Integer, String> titlesDataRDD = setUpTitlesDataRDD(testMode, sc);
//
//        //Step 1 - > Removing the duplicates
//
//        viewDataRDD = viewDataRDD.distinct();
//        chapterDataRDD = chapterDataRDD.distinct();
//        titlesDataRDD = titlesDataRDD.distinct();
//
//        //Step 2 - > Joining the RDDs by course id
//
//        JavaPairRDD<Integer, Tuple2<Integer, String>> viewChapterJoin = viewDataRDD.join(chapterDataRDD);
////        JavaPairRDD<Integer, Tuple2<Tuple2<Integer, String>, String>> fullJoin = viewChapterJoin.join(titlesDataRDD);
//
//        //Step 3 - > Drop the chapter id
//        JavaPairRDD<Integer, Tuple2<String, Integer>> courseJoin =
//                viewChapterJoin.mapValues(v -> new Tuple2<>(v._2, v._1));
//        //Step 4 - >Count Views for User/Course
//        //reduce we have to run
//        JavaPairRDD<Integer, Tuple2<String, Integer>> courseJoinCount = courseJoin.
//                mapValues(v -> new Tuple2<>(v._1, 1)).
//                reduceByKey((a,b) -> new Tuple2<>(a._1, a._2 + b._2));
//
//        //Step 5 -> Drop the User ID
//        JavaPairRDD<Tuple2<Integer, String>, Integer> courseJoinCountFixed =
//                courseJoin.mapToPair(v -> new Tuple2<>(
//                                new Tuple2<>(v._1, v._2._1), 1))
//                        .reduceByKey((a, b) -> a + b);
//
//        //Step 6 - > How many chapters per course
//        JavaPairRDD<String, Integer> chaptersPerCourse = chapterDataRDD
//                .mapToPair(v -> new Tuple2<>(v._2, 1))
//                .reduceByKey((a, b) -> a + b);
//
//        //Step 7 -> calculate the percentage of course completed by each user
//        JavaPairRDD<Tuple2<Integer, String>, Double> percentageCourseCompleted =
//                courseJoinCountFixed
//                        .mapToPair(v -> new Tuple2<>(v._1._2, new Tuple2<>(v._1._1, v._2))) // (course, (user, views))
//                        .join(chaptersPerCourse)
//                        .mapToPair(v -> {
//                            String course = v._1;
//                            Integer user = v._2._1._1;
//                            Integer views = v._2._1._2;
//                            Integer total = v._2._2;
//
//                            double percent = (double) views / total * 100;
//                            return new Tuple2<>(new Tuple2<>(user, course), percent);
//                        });
//
//         //Step 8 -> Convert to scores
//        //course id   total
//
//
//        sc.close();
//    }
//}
import org.apache.log4j.Logger;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Arrays;
import java.util.List;

public class Main{

    // Toggle between test data and real data
    static boolean testMode = true;

    public static void main(String[] args) {


        // ─────────────────────────────────────────
        // Load raw data (test mode uses inline lists)
        // ─────────────────────────────────────────
//        JavaPairRDD<Integer, Integer> viewData;   // (userId, chapterId)
//        JavaPairRDD<Integer, Integer> chapterData; // (chapterId, courseId)
//        JavaPairRDD<Integer, String>  titlesData;  // (courseId, title)
//
//        if (testMode) {
//            // Inline test data from the PDF
//            List<Tuple2<Integer, Integer>> views = Arrays.asList(
//                    new Tuple2<>(14, 96),
//                    new Tuple2<>(14, 97),
//                    new Tuple2<>(13, 96),
//                    new Tuple2<>(13, 96),   // duplicate – will be removed
//                    new Tuple2<>(13, 96),   // duplicate – will be removed
//                    new Tuple2<>(14, 99),
//                    new Tuple2<>(13, 100)
//            );
//
//            List<Tuple2<Integer, Integer>> chapters = Arrays.asList(
//                    new Tuple2<>(96,  1),
//                    new Tuple2<>(97,  1),
//                    new Tuple2<>(98,  1),
//                    new Tuple2<>(99,  2),
//                    new Tuple2<>(100, 3),
//                    new Tuple2<>(101, 3),
//                    new Tuple2<>(102, 3),
//                    new Tuple2<>(103, 3),
//                    new Tuple2<>(104, 3),
//                    new Tuple2<>(105, 3),
//                    new Tuple2<>(106, 3),
//                    new Tuple2<>(107, 3),
//                    new Tuple2<>(108, 3),
//                    new Tuple2<>(109, 3)
//            );
//
//            List<Tuple2<Integer, String>> titles = Arrays.asList(
//                    new Tuple2<>(1, "How to train your dragon"),
//                    new Tuple2<>(2, "Intro to Spark"),
//                    new Tuple2<>(3, "Mastering Java")
//            );
//
//            viewData    = sc.parallelizePairs(views);
//            chapterData = sc.parallelizePairs(chapters);
//            titlesData  = sc.parallelizePairs(titles);
//
//        } else {
//            // Real data from disk (CSV files, no header)
//            // Format: userId,chapterId
//            viewData = sc.textFile("src/main/resources/viewing figures/views")
//                    .mapToPair(line -> {
//                        String[] cols = line.split(",");
//                        return new Tuple2<>(Integer.parseInt(cols[0].trim()),
//                                Integer.parseInt(cols[1].trim()));
//                    });
//
//            // Format: chapterId,courseId
//            chapterData = sc.textFile("src/main/resources/viewing figures/chapters")
//                    .mapToPair(line -> {
//                        String[] cols = line.split(",");
//                        return new Tuple2<>(Integer.parseInt(cols[0].trim()),
//                                Integer.parseInt(cols[1].trim()));
//                    });
//
//            // Format: courseId,title
//            titlesData = sc.textFile("src/main/resources/viewing figures/titles.csv")
//                    .mapToPair(line -> {
//                        String[] cols = line.split(",", 2); // title may contain commas
//                        return new Tuple2<>(Integer.parseInt(cols[0].trim()),
//                                cols[1].trim());
//                    });
//        }
//
//        // ─────────────────────────────────────────────────────────────────
//        // EXERCISE 1 – Chapter count per course
//        // ─────────────────────────────────────────────────────────────────
//        // chapterData: (chapterId, courseId)
//        // Swap to (courseId, 1) then reduceByKey to count chapters per course
//        JavaPairRDD<Integer, Long> chaptersPerCourse = chapterData
//                .mapToPair(t -> new Tuple2<>(t._2(), 1L))
//                .reduceByKey(Long::sum);
//
//        System.out.println("\n=== Exercise 1: Chapters per Course ===");
//        chaptersPerCourse.sortByKey().foreach(t ->
//                System.out.println("courseId=" + t._1() + "  chapters=" + t._2()));
//
//        // ─────────────────────────────────────────────────────────────────
//        // EXERCISE 2 – Course ranking by weighted score
//        // ─────────────────────────────────────────────────────────────────
//
//        // Step 1: Remove duplicate (userId, chapterId) views
//        JavaPairRDD<Integer, Integer> uniqueViews = viewData.distinct();
//
//        // Step 2: Re-key viewData on chapterId so we can join with chapterData
//        // (chapterId, userId)
//        JavaPairRDD<Integer, Integer> viewsByChapter = uniqueViews
//                .mapToPair(t -> new Tuple2<>(t._2(), t._1()));
//
//        // Join with chapterData (chapterId, courseId) → (chapterId, (userId, courseId))
//        JavaPairRDD<Integer, Tuple2<Integer, Integer>> joined =
//                viewsByChapter.join(chapterData);
//
//        // Step 3: Drop chapterId – key becomes (userId, courseId), value = 1
//        JavaPairRDD<Tuple2<Integer, Integer>, Long> userCourseOnes = joined
//                .mapToPair(t -> new Tuple2<>(
//                        new Tuple2<>(t._2()._1(), t._2()._2()), 1L));
//
//        // Step 4: Count chapters watched per (userId, courseId)
//        JavaPairRDD<Tuple2<Integer, Integer>, Long> userCourseViews =
//                userCourseOnes.reduceByKey(Long::sum);
//
//        // Step 5: Drop userId – key becomes courseId, value = chaptersWatched
//        JavaPairRDD<Integer, Long> courseViews = userCourseViews
//                .mapToPair(t -> new Tuple2<>(t._1()._2(), t._2()));
//
//        // Step 6: Join with chaptersPerCourse to get (courseId, (watched, total))
//        JavaPairRDD<Integer, Tuple2<Long, Long>> courseViewsWithTotal =
//                courseViews.join(chaptersPerCourse);
//
//        // Step 7: Convert to percentage (double)
//        JavaPairRDD<Integer, Double> coursePercent = courseViewsWithTotal
//                .mapToPair(t -> {
//                    double pct = (double) t._2()._1() / (double) t._2()._2();
//                    return new Tuple2<>(t._1(), pct);
//                });
//
//        // Step 8: Convert percentage to score
//        JavaPairRDD<Integer, Integer> courseScores = coursePercent
//                .mapToPair(t -> {
//                    double pct = t._2();
//                    int score;
//                    if      (pct > 0.90) score = 10;
//                    else if (pct > 0.50) score = 4;
//                    else if (pct > 0.25) score = 2;
//                    else                 score = 0;
//                    return new Tuple2<>(t._1(), score);
//                });
//
//        // Step 9: Total score per course
//        JavaPairRDD<Integer, Integer> courseTotals =
//                courseScores.reduceByKey(Integer::sum);
//
//        System.out.println("\n=== Exercise 2: Course Scores (unsorted) ===");
//        courseTotals.foreach(t ->
//                System.out.println("courseId=" + t._1() + "  total=" + t._2()));
//
//        // ─────────────────────────────────────────────────────────────────
//        // EXERCISE 3 – Join with titles & sort descending
//        // ─────────────────────────────────────────────────────────────────
//        // Swap totals to (courseId, score) then join with titlesData
//        JavaPairRDD<Integer, Tuple2<Integer, String>> withTitles =
//                courseTotals.join(titlesData);
//
//        // Swap to (score, title) so we can sort by score descending
//        // sortByKey is ascending; negate the key to sort descending
//        JavaPairRDD<Integer, String> sortable = withTitles
////                .mapToPair(t -> new Tuple2<>(-t._2()._1(), t._2()._2()));
////
////        List<Tuple2<Integer, String>> results = sortable.sortByKey().collect();
////
////        System.out.println("\n=== Exercise 3: Final Ranking ===");
////        System.out.printf("%-5s  %-40s%n", "Score", "Title");
////        System.out.println("-".replace(48));
////        for (Tuple2<Integer, String> r : results) {
////            System.out.printf("%-5d  %-40s%n", -r._1(), r._2());
////        }
        System.setProperty("hadoop.home.dir", "c:\\hadoop");
        Logger.getLogger("org.apache").setLevel(Level.WARN);
//
//        //RDD datasets
//        SparkConf conf = new SparkConf().setAppName("startingSpark").setMaster("local[*]"); //local[*] means use all cores on the local machine
//        JavaSparkContext sc = new JavaSparkContext(conf); //create a Java version of the SparkContext - the main entry point for Spark functionality

        SparkSession spark = SparkSession.builder()
                .appName("testing sql")
                .master("local[*]")
                .config("spark.sql.warehouse.dir", "file:///c:/tmp")// Set warehouse dir for Spark SQL
                .getOrCreate();;

        Dataset<Row> dataset = spark.read().option("header", true).csv("src/main/resources/exams/students.csv");
        dataset.show();

        long rows = dataset.count();
        System.out.println("Total rows: " + rows);




        spark.stop();
        //        sc.close();
    }
}