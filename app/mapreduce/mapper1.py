#!/usr/bin/env python3
import sys
import re

"""
Input format: {doc_id}\t{title}\t{content}
Output: {term}:{doc_id}\t{title}\t1
"""

def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        parts = line.strip().split('\t')
        if len(parts) != 3:
            raise ValueError("Incorrect data format")
        
        doc_id, title, content = parts

        content = re.sub(r'[^\w\s]|_', ' ', content)
    
        for term in content.split():
            term = term.strip()
            if term:
                cleaned_term = term.lower()
                print(f"{cleaned_term}:{doc_id}\t{title}\t1")     

if __name__ == "__main__":
    main()