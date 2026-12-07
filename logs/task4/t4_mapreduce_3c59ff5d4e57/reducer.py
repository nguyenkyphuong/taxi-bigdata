
import sys

current_key = None
total = 0

for line in sys.stdin:

    key, value = line.rstrip("\n").split("\t", 1)
    value = int(value)

    if key != current_key:

        if current_key is not None:
            print(current_key + "\t" + str(total))

        current_key = key
        total = value

    else:
        total += value

if current_key is not None:
    print(current_key + "\t" + str(total))
