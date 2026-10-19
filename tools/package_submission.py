#!/usr/bin/env python3
"""Build the Canvas ZIP and check its contents before replacing the destination."""
import argparse
import os
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parents[1]
EXCLUDED = {'.git', 'out', '__pycache__', '.pytest_cache', '__MACOSX', 'report'}


def source_files():
    for path in sorted(ROOT.rglob('*')):
        if not path.is_file():
            continue
        relative = path.relative_to(ROOT)
        if any(part in EXCLUDED for part in relative.parts):
            continue
        if path.name == '.DS_Store' or path.suffix in {'.pyc', '.pyo'} or '.zip' in path.suffixes:
            continue
        if relative.parts[:2] == ('resources', 'wiki-full') and path.name != 'README.md':
            continue
        yield path, relative


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('destination', type=Path)
    parser.add_argument('--report', type=Path, default=ROOT / 'report/report.pdf')
    args = parser.parse_args()
    report = args.report.resolve()
    if not report.is_file() or report.read_bytes()[:5] != b'%PDF-':
        parser.error('a compiled PDF report is required')
    destination = args.destination.resolve()
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix('.zip.building')
    expected = {'CS511_Project2_Report.pdf'}
    with zipfile.ZipFile(temporary, 'w', zipfile.ZIP_DEFLATED) as archive:
        archive.write(report, 'CS511_Project2_Report.pdf')
        for path, relative in source_files():
            name = 'cs511p2/' + relative.as_posix()
            archive.write(path, name)
            expected.add(name)
    with zipfile.ZipFile(temporary) as archive:
        assert archive.testzip() is None
        assert set(archive.namelist()) == expected
        assert archive.read('CS511_Project2_Report.pdf') == report.read_bytes()
        for path, relative in source_files():
            assert archive.read('cs511p2/' + relative.as_posix()) == path.read_bytes()
    os.replace(temporary, destination)
    print('Verified Canvas ZIP: %s (%d files)' % (destination, len(expected)))


if __name__ == '__main__':
    main()
