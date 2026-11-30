"""Keep the README's local links and executable examples in step with the CLI."""
import re
import shlex
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / 'README.md').read_text()


class ReadmeTests(unittest.TestCase):
    def test_local_links(self):
        for target in re.findall(r'\]\(([^ )]+)\)', README):
            if '://' not in target:
                with self.subTest(target=target):
                    self.assertTrue((ROOT / target.split('#')[0]).exists())

    def test_documented_cli_flags_and_test_names(self):
        helps = {}
        for block in re.findall(r'```bash\n(.*?)```', README, re.DOTALL):
            for line in block.splitlines():
                cmd = shlex.split(line, comments=True)
                if 'python' not in cmd:
                    continue
                args = cmd[cmd.index('python') + 1:]
                if args[:1] != ['-m']:
                    continue
                module = args[1]
                if module == 'unittest':
                    for name in (arg for arg in args if arg.startswith('tests.')):
                        suite = unittest.defaultTestLoader.loadTestsFromName(name)
                        self.assertGreater(suite.countTestCases(), 0)
                        self.assertFalse(unittest.defaultTestLoader.errors)
                    continue
                if module not in helps:
                    helps[module] = subprocess.check_output([sys.executable, '-m', module, '--help'],
                                                           cwd=ROOT, text=True)
                for arg in args[2:]:
                    if arg.startswith('-'):
                        with self.subTest(module=module, flag=arg):
                            self.assertRegex(helps[module], r'(?<![\w-])' + re.escape(arg) + r'(?![\w-])')
