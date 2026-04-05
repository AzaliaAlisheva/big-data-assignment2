#!/usr/bin/env python3
import sys

"""
Input format: {term}:{doc_id}\t{title}\t{cnt}
Output: {term}\t{doc_id}\t{cnt}
"""

def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        term_doc, title, cnt = line.split('\t')
        term, doc_id = term_doc.split(':', 1)
        
        print(f"{term}\t{doc_id}\t{cnt}")

if __name__ == "__main__":
    main()