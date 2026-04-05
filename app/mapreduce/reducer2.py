#!/usr/bin/env python3
import sys

def main():
    current_doc = None
    current_title = None
    total_cnt = 0

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        doc_id, title, cnt = line.split('\t')
        cnt = int(cnt)
        
        if doc_id != current_doc:
            if current_doc:
                print(f"{current_doc}\t{current_title}\t{total_cnt}")
                
            current_doc = doc_id
            current_title = title
            total_cnt = 0

        total_cnt += cnt

    if current_doc:
        print(f"{current_doc}\t{current_title}\t{total_cnt}")

if __name__ == "__main__":
    main()