import re
import sys

for line in sys.stdin:
    # Normalize to lowercase and strip punctuation
    words = re.findall(r"[a-z0-9]+", line.lower())
    for word in words:
        print(f"{word}\t1")
