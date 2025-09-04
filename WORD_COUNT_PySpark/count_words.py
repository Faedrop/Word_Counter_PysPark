# code for a word counter using pyspark while learning pyspark
import os
import sys


os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from pyspark.sql import SparkSession
from pyspark import SparkContext, SparkConf
import re
from collections import Counter

# starting spark session 
spark = SparkSession.builder \
    .appName("wordcount") \
    .master("local[*]") \
    .getOrCreate()

#for spark context

sc= spark.sparkContext
sc.setLogLevel("WARN")   #Verbose means containing more information or detail than is necessary. / WARN = less info in log


print("Spark is ready!")

file_path = "C:/Users/Safae/Desktop/my_test.txt"

lines_rdd = sc.textFile(file_path)   # read file into RDD

print("File loaded into RDD!")


print(f"\nRDD info:")
print(f"- Number of partitions: {lines_rdd.getNumPartitions()}")
print(f"- Number of lines: {lines_rdd.count()}")


print("\nFirst few lines:")
for i, line in enumerate(lines_rdd.take(3)):
    print(f"Line {i+1}: '{line.strip()}'")

def clean_and_split(line): #Take a line of text and return a list of clean words
    # Remove punctuation and convert to lowercase
    clean_line = re.sub(r'[^a-zA-Z\s]', '', line.lower())
    # Split into words and remove empty strings
    words = [word for word in clean_line.split() if word]
    return words

# Apply our function to each line - this returns multiple words per line
words_rdd = lines_rdd.flatMap(clean_and_split)

print("Applied flatMap transformation!")
# exemple for understanding ::// Input: ['The quick brown fox', 'jumps over the lazy dog']
#                            //Output: ['the', 'quick', 'brown', 'fox', 'jumps', 'over', 'the', 'lazy', 'dog']

print(f"\nTotal words found: {words_rdd.count()}")
print("First 10 words:")
print(words_rdd.take(10))
# to create key-value pairs we using map
# key-value pairs  = (word X , n time it repeated) -> (word, 1)
def word_to_pair(word):
    return (word, 1)
# Mapping each word to (word, 1)
word_pairs_rdd = words_rdd.map(word_to_pair)

print("Applied map transformation!")

print("\nFirst 10 word pairs:")
print(word_pairs_rdd.take(10))

# now we count words (using reduceByKey)
# WHAT IS reduceByKey? ->
#groups all the values that share the same key and then applies a function to combine all those values into a single,
#final value for that key.
print("\n Counting words with reduceByKey..")
# for this function to understand what it does :: 
# I am passing the add_counts function as an argument to reduceByKey. 
# Spark will use this function to combine the values.
def add_counts(count1, count2):
    return count1 + count2

word_counts_rdd = word_pairs_rdd.reduceByKey(add_counts)
print("Applied reduceByKey transformation!")

print("\nGetting the final results...")
# this to trigger all transformations we did.
all_word_counts = word_counts_rdd.collect()
print("✅ Collected all results!")
print(f"Found {len(all_word_counts)} unique words")
# Sorting by count (descending)
sorted_counts = sorted(all_word_counts, key=lambda x: x[1], reverse=True)

print("\nTOP 10 MOST FREQUENT WORDS:")
print("-" * 30)
for word, count in sorted_counts[:10]:
    print(f"{word:12} : {count} times")

# WHY SAVE RESULT ?The "Save" is the Action that Triggers the Computation
# help :: collect() and take() are actions, but they bring the data back to your single driver program. 
# Saving to a file is the most common and practical action for a real job.
print("\nSaving results...")
# Convert to string format for saving

# what is lambda : A lambda is a way to create a small, anonymous (unnamed) function right where you need it. 
# It's a shortcut for when you don't want to formally define a function using def.
results_rdd = word_counts_rdd.map(lambda pair: f"{pair[0]}: {pair[1]}")
# Collect results and save using Python
results = all_word_counts
with open("word_count_results.txt", "w") as f:
    for word, count in results:
        f.write(f"{word}: {count}\n")
print("Results saved to word_count_results.txt")


print("\nCleanup...")
# Always stop Spark when you're done
spark.stop()
print("Spark session stopped.")
