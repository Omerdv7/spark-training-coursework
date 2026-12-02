import sys

from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex2-word-count")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # All words with their counts, cached because two actions use it
    all_counts = text_file.flatMap(lambda line: line.split(" ")) \
        .map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .cache()

    counts = all_counts.filter(lambda x: len(x[0])>5)

    # "takeOrdered" is an action.
    list = counts.takeOrdered(40, key = lambda x: -x[1])

    print("------------------------------------------")
    # print (repr(list)[1:-1])
    print(*list, sep="\n")
    print("------------------------------------------")

    # Second action: number of distinct words (empty string is not a word)
    total = all_counts.filter(lambda x: x[0] != "").count()
    print("Total distinct words found:", total)
    print("------------------------------------------")
