#!/usr/bin/env python3
import sys

"""
Input format: {term}\t{total_term_freq}\t{doc_id1}:{tf1}\t{doc_id2}:{tf2}\t...
Output: {term}\t{doc_freq}
"""

def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        term, _total_term_freq, postings = line.split('\t', 2)
        doc_freq = len(postings.split('\t'))
        
        print(f"{term}\t{doc_freq}")

if __name__ == "__main__":
    main()