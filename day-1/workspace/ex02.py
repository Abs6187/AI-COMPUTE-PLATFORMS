lines = [
    "Spark runs in memory",
    "Hadoop uses disk",
    "Spark is fast",
]

counts = {} # stored in single-machine RAM (fails on terabyte files)

for line in lines:
    for word in line.lower().split():
        counts[word] = counts.get(word, 0) + 1

for word, freq in counts.items():
    print(f"{word}\t{freq}")