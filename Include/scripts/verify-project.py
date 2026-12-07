"""Check project files and compile Groovy using the installed Katalon libraries."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import xml.etree.ElementTree as ET

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--katalon-home', default='/Applications/Katalon Studio.app/Contents/Eclipse',
                    help='Katalon directory containing plugins/, configuration/ and jre/')
parser.add_argument('--live', action='store_true', help='Require running Order API and Kafka')
args = parser.parse_args()
root = Path(__file__).resolve().parents[2]
os.chdir(root)
app = Path(args.katalon_home)
java = app / 'jre/bin/java'
assert java.is_file(), f'Katalon bundled Java not found: {java}'
for folder, pattern in [('Test Cases', '*.tc'), ('Test Suites', '*.ts'), ('Object Repository', '*.rs'), ('Profiles', '*.glbl')]:
    files = list((root / folder).rglob(pattern))
    assert files, f'Missing {folder} files'
    for file in files:
        xml = ET.parse(file)
        if pattern == '*.tc':
            scripts = list((root / 'Scripts' / file.relative_to(root / folder).with_suffix('')).glob('Script*.groovy'))
            assert len(scripts) == 1, f'Expected one script for {file}'
        if pattern == '*.ts':
            links = xml.findall('testCaseLink')
            assert links, f'Suite has no cases: {file}'
            for link in links:
                assert (root / (link.findtext('testCaseId') + '.tc')).is_file(), f'Broken suite link: {file}'
ET.parse(root / 'katalon-ifg.prj')
assert len({p.stem for p in (root / 'Scripts').rglob('*.groovy')}) == len(list((root / 'Scripts').rglob('*.groovy'))), 'Duplicate script class names'
print('PASS: Native project XML, test case scripts and suite links', flush=True)

compiler = sorted((app / 'plugins').glob('org.codehaus.groovy_*/lib/groovy-*-indy.jar'))
assert compiler, 'Installed Groovy compiler not found'
# Katalon ships its JSON module in this bundled library.
json_jar = app / 'configuration/resources/lib/groovy-3.0.17.jar'
assert json_jar.is_file(), 'Katalon bundled Groovy JSON library not found; check installation version'
kafka = root / 'Drivers/kafka-clients-3.9.1.jar'
assert kafka.is_file(), 'Run python3 Include/scripts/install-kafka-client.py first'
jars = [compiler[0], json_jar] + list((app / 'plugins').glob('*.jar'))
jars += list((app / 'configuration/resources/lib').glob('*.jar')) + [kafka]
with tempfile.TemporaryDirectory(prefix='katalon-ifg-verify-') as tmp:
    output = Path(tmp)
    profile = ET.parse(root / 'Profiles/default.glbl')
    fields = []
    for variable in profile.findall('GlobalVariableEntity'):
        name = variable.findtext('name')
        assert name.isidentifier(), f'Invalid GlobalVariable name: {name}'
        value = variable.findtext('initValue')
        if variable.findtext('valueType') == 'STRING':
            assert value.startswith("'") and value.endswith("'"), 'Expected quoted profile string'
            literal = json.dumps(value[1:-1]).replace('$', '\\$')
        else:
            literal = str(int(value))
        fields.append(f'static def {name} = {literal}')
    generated = output / 'GlobalVariable.groovy'
    generated.write_text('package internal\nclass GlobalVariable {\n' + '\n'.join(fields) + '\n}\n')
    cp = os.pathsep.join(str(p) for p in jars)
    sources = [generated] + list((root / 'Keywords').rglob('*.groovy')) + list((root / 'Scripts').rglob('*.groovy'))
    result = subprocess.run([str(java), '-cp', cp, 'org.codehaus.groovy.tools.FileSystemCompiler',
                             '-d', str(output)] + [str(p) for p in sources])
    if result.returncode:
        raise SystemExit(result.returncode)
    print('PASS: All custom keywords and test scripts compile against installed Katalon libraries', flush=True)
    if args.live:
        result = subprocess.run([str(java), '-cp', str(output) + os.pathsep + cp,
                                 'groovy.ui.GroovyMain', 'Include/scripts/verify-live.groovy'])
        raise SystemExit(result.returncode)
