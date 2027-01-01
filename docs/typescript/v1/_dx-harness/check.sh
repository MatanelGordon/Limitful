#!/bin/sh
# Check the actual declarations and examples from the TypeScript guide.
set -eu
cd "$(dirname "$0")"
python3 - <<'PY'
from pathlib import Path
import re
import subprocess
import tempfile

guide = Path('..')
# npm workspaces hoist tsc to the workspace root.
tsc = Path('../../../../typescript/node_modules/.bin/tsc')
if not tsc.is_file():
    raise SystemExit('Install the workspace dependencies with npm --prefix typescript ci')

def blocks(name):
    return re.findall(r'^```ts\n(.*?)^```', (guide / name).read_text(), re.S | re.M)

types = [block for block in blocks('controller.md')
         if block.startswith(('export ', 'declare const durationBrand'))]
examples = [block for block in blocks('README.md') if 'pending.orThrow()' in block]
if len(examples) != 1:
    raise SystemExit('Expected the single-submission orThrow example in README.md')

with tempfile.TemporaryDirectory() as folder:
    source = Path(folder, 'results.mts')
    source.write_text('\n'.join([*types, Path('results.ts').read_text(), *examples,
                                 'check(user === sameUser);']))
    subprocess.run([tsc, '--ignoreConfig', '--strict', '--target', 'ES2022',
                    '--module', 'NodeNext', '--lib', 'ES2022,DOM', source], check=True)
    subprocess.run(['node', source.with_suffix('.mjs')], check=True)
    print('TypeScript result and promise checks passed')
PY
