#!/usr/bin/env python3
"""ETL pipeline: stages, transformations, validation, error handling."""
import sys, json, time
from collections import defaultdict

class Stage:
    def __init__(self, name, fn, on_error=None):
        self.name,self.fn,self.on_error = name,fn,on_error
        self.stats = {"processed":0,"errors":0,"duration":0}
    def process(self, data):
        start = time.time()
        try:
            result = self.fn(data); self.stats["processed"] += 1
            self.stats["duration"] += time.time()-start; return result
        except Exception as e:
            self.stats["errors"] += 1
            if self.on_error: return self.on_error(data, e)
            raise

class Pipeline:
    def __init__(self, name): self.name = name; self.stages = []; self.dead_letter = []
    def add(self, stage): self.stages.append(stage); return self
    def run(self, data_source):
        results = []; errors = 0
        for item in data_source:
            current = item
            try:
                for stage in self.stages:
                    current = stage.process(current)
                    if current is None: break
                if current is not None: results.append(current)
            except Exception as e:
                self.dead_letter.append({"item":item,"error":str(e)})
                errors += 1
        return results
    def stats(self):
        return {s.name: s.stats for s in self.stages}

def main():
    pipeline = Pipeline("User ETL")
    pipeline.add(Stage("extract", lambda d: {**d, "extracted":True}))
    pipeline.add(Stage("validate", lambda d: d if d.get("email") and "@" in d["email"] else None))
    pipeline.add(Stage("transform", lambda d: {**d, "email":d["email"].lower(), "name":d.get("name","").title()}))
    pipeline.add(Stage("enrich", lambda d: {**d, "domain":d["email"].split("@")[1]}))
    source = [
        {"name":"alice","email":"Alice@Example.COM","age":30},
        {"name":"bob","email":"bob@test.org","age":25},
        {"name":"charlie","email":"","age":35},
        {"name":"diana","email":"Diana@Corp.IO","age":28},
    ]
    results = pipeline.run(source)
    print(f"  Input: {len(source)}, Output: {len(results)}, DLQ: {len(pipeline.dead_letter)}")
    for r in results: print(f"    {r['name']} <{r['email']}> ({r['domain']})")
    print(f"  Stage stats: {json.dumps(pipeline.stats(), indent=2)}")

if __name__ == "__main__": main()
