import sys

# read one line at a time from STDIN
for line in sys.stdin:
    for word in line.strip().lower().split():
        print(f"{word}\t1")