#!/usr/bin/env python3
import sys

def main():
    current_key = None
    current_title = None
    total_cnt = 0

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        key, title, cnt = line.split('\t')
        cnt = int(cnt)
        
        if key != current_key:
            if current_key:
                print(f"{current_key}\t{current_title}\t{total_cnt}")
                
            current_key = key
            current_title = title
            total_cnt = 0

        total_cnt += cnt

    if current_key:
        print(f"{current_key}\t{current_title}\t{total_cnt}")

if __name__ == "__main__":
    main()