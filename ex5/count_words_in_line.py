import sys

from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("count_words_in_line")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # Turn every line into a pair: (number of words, line)
    line_counts = text_file.map(lambda line: (len(line.split()), line))

    # "reduce" is an action: keep the pair with the bigger number of words
    longest = line_counts.reduce(lambda a, b: a if a[0] >= b[0] else b)

    print("------------------------------------------")
    print("Biggest number of words in a line:", longest[0])
    print("The line:")
    print(longest[1])
    print("------------------------------------------")
