"""A module-level name defined twice in the pipeline silently replaces the
first definition for every fetcher that reads it: Sugar Land's first
constants were `SL_`, which is Salt Lake County's prefix, and would have
handed Salt Lake's postbacks Sugar Land's page and 10 s delay. Each source
keeps a prefix of its own."""
import ast
import collections
import os
import unittest

ROOT = os.path.join(os.path.dirname(__file__), '..')


class NamesTest(unittest.TestCase):

    def test_no_top_level_name_is_defined_twice(self):
        for name in ('dinescores_pipeline.py', 'jev_reader.py'):
            with open(os.path.join(ROOT, name)) as f:
                tree = ast.parse(f.read())
            seen = collections.defaultdict(list)
            for node in tree.body:
                targets = []
                if isinstance(node, ast.Assign):
                    targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
                elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                    targets = [node.target.id]
                elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    targets = [node.name]
                for t in targets:
                    seen[t].append(node.lineno)
            twice = {k: v for k, v in seen.items() if len(v) > 1}
            self.assertEqual(twice, {}, f'{name}: defined more than once (lines)')


if __name__ == '__main__':
    unittest.main()
