import sys

current_word, current_count = None, 0

# assumption: output of the following is fed through stdin
# cat data.txt | python ex03_mapper.py | sort 

for line in sys.stdin:
    parts = line.strip().split("\t")
    if len(parts) != 2:
        continue
    word, count = parts[0], int(parts[1])

    if word == current_word:
        current_count += count
    else:
        if current_word is not None:
            print(f"{current_word}\t{current_count}")
        current_word = word
        current_count = count

if current_word is not None:
    print(f"{current_word}\t{current_count}")