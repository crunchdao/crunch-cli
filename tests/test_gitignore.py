import pathlib

import pytest

from crunch.command.push._gitignore import GitIgnore, IgnorePattern


def _write(root: pathlib.Path, files: dict[str, str]) -> None:
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")


@pytest.mark.parametrize(
    ("pattern", "ignored", "kept"),
    [
        # without a slash, the name is matched at any depth
        ("*.log", ["x.log", "a/b/x.log"], ["x.log.txt", "log"]),
        ("cache", ["cache", "a/cache", "cache/x.txt"], ["cache2", "a/cache.txt"]),
        ("cache/", ["cache/x.txt", "a/cache/b/x.txt"], ["cache", "a/cache"]),

        # with a slash, the path starts from the directory of the pattern
        ("/x.txt", ["x.txt"], ["a/x.txt"]),
        ("a/x.txt", ["a/x.txt"], ["b/a/x.txt"]),
        ("a/*", ["a/x.txt", "a/b/x.txt"], ["x.txt"]),
        ("a/*.txt", ["a/x.txt"], ["a/b/x.txt"]),

        ("**/x.txt", ["x.txt", "a/b/x.txt"], ["a/y.txt"]),
        ("a/**/x.txt", ["a/x.txt", "a/b/c/x.txt"], ["x.txt", "b/x.txt"]),
        ("a/**", ["a/x.txt", "a/b/x.txt"], ["a", "b/x.txt"]),
        ("a**/x.txt", ["a/x.txt", "ab/x.txt"], ["a/b/x.txt"]),

        ("?.txt", ["x.txt"], ["xy.txt", ".txt"]),
        ("[a-c].txt", ["b.txt"], ["d.txt", "[a-c].txt"]),
        ("[!a-c].txt", ["d.txt"], ["b.txt"]),
        ("[]x].txt", ["].txt", "x.txt"], ["y.txt"]),
        ("[[:digit:]].txt", ["1.txt"], ["x.txt"]),
        ("a[!b]c", ["adc"], ["a/c"]),

        ("\\#x", ["#x"], ["x"]),
        ("\\!x", ["!x"], ["x"]),
        ("\\*", ["*"], ["x"]),
        ("x.txt   ", ["x.txt"], ["x.txt   "]),
        ("x\\ ", ["x "], ["x"]),
        ("a.b+(c)", ["a.b+(c)"], ["aXb+(c)", "a.bb(c)"]),
    ],
)
def test_patterns(pattern: str, ignored: list[str], kept: list[str]):
    git_ignore = GitIgnore.from_lines([pattern])

    assert [path for path in ignored if not git_ignore.is_ignored(path)] == []
    assert [path for path in kept if git_ignore.is_ignored(path)] == []


@pytest.mark.parametrize("line", ["", "   ", "# comment", "/", "!", "[a-", "[[:unknown:]]", "x\\"])
def test_lines_that_match_nothing(line: str):
    assert IgnorePattern.parse(line) is None


def test_the_last_matching_pattern_wins():
    assert not GitIgnore.from_lines(["*.log", "!keep.log"]).is_ignored("keep.log")
    assert GitIgnore.from_lines(["!keep.log", "*.log"]).is_ignored("keep.log")


def test_nothing_is_included_again_inside_an_ignored_directory():
    assert GitIgnore.from_lines(["out/", "!out/keep.txt"]).is_ignored("out/keep.txt")

    git_ignore = GitIgnore.from_lines(["out/*", "!out/keep.txt"])
    assert not git_ignore.is_ignored("out/keep.txt")
    assert git_ignore.is_ignored("out/other.txt")


def test_lines_of_a_directory_only_apply_inside_it():
    git_ignore = GitIgnore.from_lines(["/x.txt", "*.log"], directory="a/b")

    assert git_ignore.is_ignored("a/b/x.txt") and git_ignore.is_ignored("a/b/c/y.log")
    assert not git_ignore.is_ignored("x.txt") and not git_ignore.is_ignored("a/y.log")


def test_the_deepest_file_wins(tmp_path: pathlib.Path):
    _write(tmp_path, {
        ".gitignore": "outside.txt\n",
        "project/.gitignore": "*.log\nout/\n",
        "project/a/.gitignore": "!keep.log\n*.tmp\n",
        "project/a/b/.gitignore": "!x.tmp\n",
        "project/out/.gitignore": "!keep.log\n",
    })

    git_ignore = GitIgnore.from_files(str(tmp_path / "project"))

    assert git_ignore.is_ignored("keep.log")
    assert not git_ignore.is_ignored("a/keep.log")
    assert not git_ignore.is_ignored("a/b/keep.log")
    assert git_ignore.is_ignored("a/other.log")
    assert git_ignore.is_ignored("a/x.tmp")
    assert not git_ignore.is_ignored("a/b/x.tmp")

    # an ignored directory cannot include its own files again
    assert git_ignore.is_ignored("out/keep.log")

    # the files above the root directory do not count
    assert not git_ignore.is_ignored("outside.txt")


def test_the_exclude_file_of_git_comes_before_the_gitignore(tmp_path: pathlib.Path):
    _write(tmp_path, {
        ".git/info/exclude": "*.log\n",
        ".gitignore": "!keep.log\n",
    })

    git_ignore = GitIgnore.from_files(str(tmp_path))

    assert git_ignore.is_ignored("x.log")
    assert not git_ignore.is_ignored("keep.log")


def test_windows_files(tmp_path: pathlib.Path):
    (tmp_path / ".gitignore").write_bytes(b"\xef\xbb\xbf*.log\r\n\xc3\xa9.txt\r\n")

    git_ignore = GitIgnore.from_files(str(tmp_path))

    assert git_ignore.is_ignored("x.log")
    assert git_ignore.is_ignored("é.txt")
