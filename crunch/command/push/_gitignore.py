"""Tells which files are ignored by `.gitignore` patterns, with the same rules as git: https://git-scm.com/docs/gitignore"""

import os
import re
from dataclasses import dataclass
from typing import Callable

# `.git/info/exclude` first, since the last matching pattern wins
_FILE_NAMES = (".git/info/exclude", ".gitignore")

# like `[:alpha:]`
_CHARACTER_CLASS_PATTERN = re.compile(r"\[:([^\]]*):\]")

_CHARACTER_CLASSES = {
    "alnum": "a-zA-Z0-9",
    "alpha": "a-zA-Z",
    "blank": r" \t",
    "cntrl": r"\x00-\x1f\x7f",
    "digit": "0-9",
    "graph": r"\x21-\x7e",
    "lower": "a-z",
    "print": r"\x20-\x7e",
    "punct": r"\x21-\x2f\x3a-\x40\x5b-\x60\x7b-\x7e",
    "space": r" \t\n\r\f\v",
    "upper": "A-Z",
    "xdigit": "0-9a-fA-F",
}


class _InvalidPatternError(Exception):
    """Git accepts such a pattern, but it never matches anything."""


@dataclass(frozen=True)
class IgnorePattern:
    expression: re.Pattern[str]
    negated: bool
    directory_only: bool
    name_only: bool

    @staticmethod
    def parse(line: str) -> "IgnorePattern | None":
        """Returns `None` for a line that cannot match anything, like a comment."""

        pattern = _strip_trailing_spaces(line)
        if pattern.startswith("#"):
            return None

        negated = pattern.startswith("!")
        if negated:
            pattern = pattern[1:]

        directory_only = pattern.endswith("/")
        if directory_only:
            pattern = pattern[:-1]

        name_only = "/" not in pattern
        pattern = pattern.removeprefix("/")

        if not pattern:
            return None

        try:
            expression = _to_expression(pattern)
        except _InvalidPatternError:
            return None

        return IgnorePattern(
            expression=re.compile(expression, re.DOTALL),
            negated=negated,
            directory_only=directory_only,
            name_only=name_only,
        )

    def matches(self, path: str, *, is_directory: bool) -> bool:
        """With a path relative to the directory of the pattern. What is inside a matching directory does not match."""

        if self.directory_only and not is_directory:
            return False

        if self.name_only:
            path = _split(path)[1]

        return self.expression.fullmatch(path) is not None


class GitIgnore:
    """
    The patterns that apply to a directory and to everything inside it.

    Every path is relative to that root directory, and separated by `/`.
    """

    def __init__(self, load_lines: Callable[[str], list[str]]):
        """`load_lines` gives the lines of the `.gitignore` of a directory, an empty string being the root."""

        self._load_lines = load_lines
        self._patterns: dict[str, list[IgnorePattern]] = {}
        self._ignored_directories: dict[str, bool] = {"": False}

    @staticmethod
    def from_files(root_directory_path: str) -> "GitIgnore":
        """Reads the `.gitignore` files of the root directory and of the ones inside it, but not of its parents."""

        return GitIgnore(lambda directory: _read_lines(os.path.join(root_directory_path, directory)))

    @staticmethod
    def from_lines(lines: list[str], *, directory: str = "") -> "GitIgnore":
        """As if the lines were written in the `.gitignore` of the directory."""

        return GitIgnore(lambda other: lines if other == directory else [])

    def is_ignored(self, file_path: str) -> bool:
        directory, _ = _split(file_path)

        # nothing can be included again inside an ignored directory
        return self._is_directory_ignored(directory) or self._is_matched(file_path, is_directory=False)

    def _is_directory_ignored(self, path: str) -> bool:
        ignored = self._ignored_directories.get(path)

        if ignored is None:
            parent, _ = _split(path)
            ignored = self._is_directory_ignored(parent) or self._is_matched(path, is_directory=True)
            self._ignored_directories[path] = ignored

        return ignored

    def _is_matched(self, path: str, *, is_directory: bool) -> bool:
        """The deepest `.gitignore` with a matching pattern decides, with the last of its matching patterns."""

        directory, relative_path = _split(path)

        while True:
            for pattern in reversed(self._get_patterns(directory)):
                if pattern.matches(relative_path, is_directory=is_directory):
                    return not pattern.negated

            if not directory:
                return False

            directory, name = _split(directory)
            relative_path = f"{name}/{relative_path}"

    def _get_patterns(self, directory: str) -> list[IgnorePattern]:
        patterns = self._patterns.get(directory)

        if patterns is None:
            patterns = self._patterns[directory] = [
                pattern
                for line in self._load_lines(directory)
                if (pattern := IgnorePattern.parse(line)) is not None
            ]

        return patterns


def _split(path: str) -> tuple[str, str]:
    directory, _, name = path.rpartition("/")
    return directory, name


def _read_lines(directory_path: str) -> list[str]:
    lines: list[str] = []

    for file_name in _FILE_NAMES:
        path = os.path.join(directory_path, file_name)
        if not os.path.isfile(path):
            continue

        with open(path, encoding="utf-8-sig", errors="replace") as fd:
            lines.extend(fd.read().split("\n"))

    return lines


def _strip_trailing_spaces(line: str) -> str:
    stripped = line.rstrip(" ")

    backslash_count = len(stripped) - len(stripped.rstrip("\\"))
    if backslash_count % 2 and stripped != line:
        return stripped + " "

    return stripped


def _to_expression(pattern: str) -> str:
    expression = ""
    position = 0

    while position < len(pattern):
        character = pattern[position]

        if character == "*":
            end = position
            while end < len(pattern) and pattern[end] == "*":
                end += 1

            starts_a_name = position == 0 or pattern[position - 1] == "/"
            ends_a_name = end == len(pattern) or pattern[end] == "/"

            if end - position == 1 or not starts_a_name or not ends_a_name:
                expression += "[^/]*"
            elif end == len(pattern):
                expression += ".+"
            else:
                expression += "(?:.+/)?"
                end += 1

            position = end

        elif character == "?":
            expression += "[^/]"
            position += 1

        elif character == "[":
            characters, position = _to_character_set(pattern, position + 1)
            expression += characters

        else:
            literal, position = _read_character(pattern, position)
            expression += re.escape(literal)

    return expression


def _to_character_set(pattern: str, position: int) -> tuple[str, int]:
    """Returns the expression of the characters between brackets, and the position after them."""

    negated = pattern.startswith(("!", "^"), position)
    if negated:
        position += 1

    characters = ""
    start = position

    # a `]` is a character like any other when it comes first
    while position == start or not pattern.startswith("]", position):
        class_match = _CHARACTER_CLASS_PATTERN.match(pattern, position)
        if class_match is not None:
            class_characters = _CHARACTER_CLASSES.get(class_match.group(1))
            if class_characters is None:
                raise _InvalidPatternError()

            characters += class_characters
            position = class_match.end()
            continue

        first, position = _read_character(pattern, position)
        last = first

        is_range = pattern.startswith("-", position) and not pattern.startswith("]", position + 1)
        if is_range:
            last, position = _read_character(pattern, position + 1)

        if first <= last:
            characters += f"{re.escape(first)}-{re.escape(last)}"

    position += 1

    if not characters:
        return "[^/]" if negated else "(?!)", position

    return f"(?!/)[{'^' if negated else ''}{characters}]", position


def _read_character(pattern: str, position: int) -> tuple[str, int]:
    """Returns the character, without the backslash escaping it, and the position after it."""

    if pattern.startswith("\\", position):
        position += 1

    if position >= len(pattern):
        raise _InvalidPatternError()

    return pattern[position], position + 1
