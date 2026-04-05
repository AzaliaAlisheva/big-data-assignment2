#!/usr/bin/env python3
import sys

def main():
    current_term = None
    doc_counts = {}

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        term, doc_id, cnt = line.split('\t')
        doc_id = int(doc_id)
        cnt = int(cnt)
        
        if current_term != term:
            if current_term:
                total_occurrences = sum(doc_counts.values())
                term_output = f"{current_term}\t{total_occurrences}"
                for doc_id, count in sorted(doc_counts.items()):
                    term_output += f"\t{doc_id}:{count}"
                print(term_output)
            
            current_term = term
            doc_counts = {}

        doc_counts[doc_id] = doc_counts.get(doc_id, 0) + cnt
        
    if current_term:
        total_occurrences = sum(doc_counts.values())
        term_output = f"{current_term}\t{total_occurrences}"
        for doc_id, count in sorted(doc_counts.items()):
            term_output += f"\t{doc_id}:{count}"
        print(term_output)

if __name__ == "__main__":
    main()