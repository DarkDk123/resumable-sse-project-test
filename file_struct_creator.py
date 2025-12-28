import argparse
import sys
from pathlib import Path
import re

def print_intro():
    print(
        """## DIRECTORY STRUCTURE CREATOR ##
    Paste a directory tree structure like below:"""
    )

BRANCH_RE = re.compile(r"(├──|└──)")


def parse_line(line: str):
    """Returns (depth, name, comment, is_dir)"""
    match = BRANCH_RE.search(line)
    if match:
        prefix = line[: match.start()]
        depth = prefix.count("│") + prefix.count("    ")
        content = line[match.end() :].strip()
    else:
        # root
        depth = 0
        content = line.strip()

    # comment
    if "  # " in content:
        name, comment = content.split("  # ", 1)
        comment = "# " + comment.strip() + "\n"
    else:
        name, comment = content, ""

    is_dir = name.endswith("/")
    name = name.rstrip("/")

    return depth, name, comment, is_dir


def build_tree(lines):
    stack = []

    for line in lines:
        if not line.strip():
            continue

        depth, name, comment, is_dir = parse_line(line)

        while len(stack) > depth:
            stack.pop()

        path = Path(name) if not stack else stack[-1] / name

        if is_dir:
            path.mkdir(parents=True, exist_ok=True)
            stack.append(path)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(comment)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", action="store_true")
    args = parser.parse_args()

    if not args.input:
        print("Use --input")
        sys.exit(1)

    print("Paste structure, then Ctrl+D:\n")
    lines = sys.stdin.read().splitlines()
    build_tree(lines)
    print("✅ Correctly nested project structure created")


if __name__ == "__main__":
    main()
