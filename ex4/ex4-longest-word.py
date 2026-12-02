import sys

from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longestword <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex4-longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    words = text_file.flatMap(lambda line: line.split()) \
        .map(lambda word: word.rstrip(",.")) \
        .filter(lambda word: word.isalpha())

    # "reduce" is an action: keep the longer word of each pair
    longest = words.reduce(lambda a, b: a if len(a) >= len(b) else b)

    print("------------------------------------------")
    print("Longest word:", longest)
    print("Number of letters:", len(longest))
    print("------------------------------------------")
