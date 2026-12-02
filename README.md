# Spark Training – Answers

**Environment:** Amazon EMR `emr-spark-8.0.0` (Spark 4.0.2, Python 3.9), region N. Virginia (us-east-1).

**Input:** three Project Gutenberg books (`1399-0.txt`, `2600-0.txt`, `5000-0.txt`). gutenberg.org was unavailable, so the course copies of the files were uploaded to S3, copied to the master node and then to HDFS at `/user/hadoop/gutenberg`.

---

## Base run

Code: [`base/spark-word-count.py`](base/spark-word-count.py)

```bash
spark-submit spark-word-count.py /user/hadoop/gutenberg/.
```

The job had two stages with 3 tasks each.

![Base run stages](base/base-stages.png)

---

## Exercise 1 – 5 tasks in the second stage

**Q1. Code:** [`ex1/ex1-word-count.py`](ex1/ex1-word-count.py)

I added `repartition(5)` before `reduceByKey`:

```python
.map(lambda word: (word, 1)) \
.repartition(5) \
.reduceByKey(lambda a, b: a + b) \
```

`repartition` causes a shuffle, so the job now has 3 stages with 3, **5** and 5 tasks. The word counts are the same as in the base run.

**Q2. Spark History – the second stage has 5 tasks:**

![Exercise 1 stages](ex1/ex1-stages.png)

---

## Exercise 2 – distinct words and caching

**Q1. Code:** [`ex2/ex2-word-count.py`](ex2/ex2-word-count.py)

- `cache()` is placed after `reduceByKey` and before the length filter, because both actions (`takeOrdered` and `count`) need the counts of all words.
- The empty string produced by `split(" ")` is not counted as a word.
- Words are split as in the original program, so differences in case or punctuation make different words.

**Q2. Output – 77,927 distinct words:**

![Exercise 2 output](ex2/ex2-output.png)

The DAG of the second job shows the cached RDD (green dot):

![Exercise 2 DAG](ex2/ex2-dag.png)

---

## Exercise 3 – reading from S3 with `s3a://`

Code: [`ex3/ex3-word-count.py`](ex3/ex3-word-count.py)

The only functional change from Exercise 2 is `"hdfs://"` → `"s3a://"`. The bucket name is passed as the parameter:

```bash
spark-submit ex3-word-count.py omer-6374-2340-6729/
```

**Q1. DAG of the first stage of the first job, reading from `s3a://omer-6374-2340-6729/`:**

![Exercise 3 DAG](ex3/ex3-dag.png)

---

## Exercise 4 – longest word

**Q1. Code:** [`ex4/ex4-longest-word.py`](ex4/ex4-longest-word.py)

Trailing commas and dots are removed first, then only words made of alphabetic characters are kept, and `reduce()` keeps the longer word of each pair.

**Q2. Output – `straightforwardness` (19 letters):**

![Exercise 4 output](ex4/ex4-output.png)

---

## Exercise 5 – line with the most words

**Q1. Code:** [`ex5/count_words_in_line.py`](ex5/count_words_in_line.py)

Each line is mapped to `(number of words, line)` and `reduce()` keeps the pair with the bigger number. A word is any sequence of characters between whitespace, and a line is a physical line in the file.

**Q2. Output – the longest line has 51 words:**

![Exercise 5 output](ex5/ex5-output.png)
