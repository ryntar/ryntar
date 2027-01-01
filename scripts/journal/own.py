"""The data directories of these scripts. They empty them at the start, so they take none that somebody else has filled."""
import os, shutil, sys


def emptied(data):
    """`data`, empty. One with files in it is refused, unless a script here has made it: beside it there is a mark then."""
    mark = data.rstrip("/") + ".of-journal-scripts"
    if os.path.lexists(data) and not os.path.isdir(data) or os.path.isdir(data) and os.listdir(data) and not os.path.exists(mark):
        sys.exit(f"{data} is not empty, and it was not made by this script: name another directory")
    os.makedirs(os.path.dirname(os.path.abspath(mark)), exist_ok=True)
    open(mark, "w").close()
    if os.path.isdir(data):
        shutil.rmtree(data)
