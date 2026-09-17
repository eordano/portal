"""The vocabulary gate: wire/frames.json is the closed contract for every
frame type portal speaks, and this suite pins server.py to it by AST walk.
See the wire/frames.json section of docs/modules/services/portal.org."""

import ast
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FRAMES = json.loads((ROOT / 'wire' / 'frames.json').read_text())
LANES = {'chat', 'audio', 'tools', 'bridge', 'admin', 'session', 'ocr', 'code'}


def is_get_t(node):
    return (isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == 'get'
            and len(node.args) >= 1
            and isinstance(node.args[0], ast.Constant)
            and node.args[0].value == 't')


class ServerVocabulary(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.tree = ast.parse((ROOT / 'server.py').read_text())

    def emitted(self):
        found = set()
        for node in ast.walk(self.tree):
            if not isinstance(node, ast.Dict):
                continue
            for key, value in zip(node.keys, node.values):
                if (isinstance(key, ast.Constant) and key.value == 't'
                        and isinstance(value, ast.Constant)
                        and isinstance(value.value, str)):
                    found.add(value.value)
        return found

    def dispatched(self):
        aliases = set()
        for node in ast.walk(self.tree):
            if (isinstance(node, ast.Assign)
                    and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and is_get_t(node.value)):
                aliases.add(node.targets[0].id)
        found = set()
        for node in ast.walk(self.tree):
            if not isinstance(node, ast.Compare):
                continue
            reads_t = (is_get_t(node.left)
                       or (isinstance(node.left, ast.Name)
                           and node.left.id in aliases))
            if not reads_t:
                continue
            for comp in node.comparators:
                if (isinstance(comp, ast.Constant)
                        and isinstance(comp.value, str)):
                    found.add(comp.value)
        return found

    def test_extraction_is_not_rotten(self):
        self.assertGreater(
            len(self.emitted()), 30,
            'the dict-literal frame extraction found almost nothing -- if '
            'server.py changed how it builds frames, update test_frames.py')
        self.assertGreater(
            len(self.dispatched()), 15,
            'the inbound dispatch extraction found almost nothing -- if '
            'server.py changed how it reads msg["t"], update test_frames.py')

    def test_emitted_frames_match_declared_outbound_exactly(self):
        emitted = self.emitted()
        declared = set(FRAMES['outbound'])
        self.assertEqual(
            set(), emitted - declared,
            'server.py emits frame types wire/frames.json does not declare '
            '-- declare them (with web/rock annotations) in portal.org')
        self.assertEqual(
            set(), declared - emitted,
            'wire/frames.json declares outbound frames server.py never '
            'emits -- remove them or restore the emission')

    def test_inbound_dispatch_matches_declared_inbound_exactly(self):
        dispatched = self.dispatched()
        declared = set(FRAMES['inbound'])
        self.assertEqual(
            set(), dispatched - declared,
            'server.py dispatches on inbound frame types wire/frames.json '
            'does not declare')
        self.assertEqual(
            set(), declared - dispatched,
            'wire/frames.json declares inbound frames server.py never '
            'dispatches on')

    def test_annotations_are_well_formed(self):
        for name, spec in FRAMES['outbound'].items():
            lanes = set(spec['lanes'])
            self.assertTrue(lanes and lanes <= LANES,
                            f'{name}: bad lanes {sorted(lanes)}')
            self.assertIn(spec['web'], ('read', 'ignored'), name)
            self.assertIn(spec['rock'], ('chat', 'audio', 'both', 'ignored'),
                          name)
            if spec['rock'] in ('chat', 'both'):
                self.assertIn('chat', lanes,
                              f'{name}: rock handles it on the chat lane '
                              'but it does not travel there')
            if spec['rock'] in ('audio', 'both'):
                self.assertIn('audio', lanes,
                              f'{name}: rock handles it on the audio lane '
                              'but it does not travel there')
        for name, spec in FRAMES['inbound'].items():
            lanes = set(spec['lanes'])
            self.assertTrue(lanes and lanes <= LANES,
                            f'{name}: bad lanes {sorted(lanes)}')
        for side in ('outbound', 'inbound'):
            for name, spec in FRAMES[side].items():
                for field, need in {**spec.get('fields', {}),
                                    **spec.get('items', {})}.items():
                    self.assertIn(need, ('required', 'optional'),
                                  f'{side}.{name}.{field}')


if __name__ == '__main__':
    unittest.main()
