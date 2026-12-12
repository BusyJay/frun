#!/usr/bin/env bash
set -euo pipefail

checker="$(cd "$(dirname "$0")" && pwd)/check-signoff.sh"
repo=$(mktemp -d)
trap 'rm -rf "$repo"' EXIT
git init -q "$repo"
cd "$repo"
export GIT_AUTHOR_NAME=Bob GIT_AUTHOR_EMAIL=bob@example.org
export GIT_COMMITTER_NAME=Alice GIT_COMMITTER_EMAIL=alice@example.org
alice='Signed-off-by: Alice <alice@example.org>'
bob='Signed-off-by: Bob <bob@example.org>'

commit() {
    git commit -q --allow-empty --no-gpg-sign -m fixture -m "$1"
}

expect() {
    local actual=pass output
    output=$(bash "$checker" "${2:-HEAD^}" HEAD 2>&1) || actual=fail
    if [[ $actual != "$1" ]]; then
        echo "Expected $1 at line ${BASH_LINENO[0]}, got $actual. $output"
        exit 1
    fi
}

commit ""
commit "$alice"
expect pass
commit ""
expect fail
commit "$alice"
expect fail HEAD~3
commit "$bob"
expect fail
commit 'Signed-off-by: Alice <bob@example.org>'
expect fail
commit 'Signed-off-by: Bob <alice@example.org>'
expect fail
commit "$alice"$'\n extra text'
expect fail
commit "$bob"$'\n'"$alice"
expect pass

# Simulate both API responses without using a network or credentials.
export GITHUB_REPOSITORY=example/repo
export GIT_COMMITTER_NAME=GitHub GIT_COMMITTER_EMAIL=noreply@github.com
gh() { echo "$verified_web_commit"; }
export -f gh
commit "$bob"
export verified_web_commit=false
expect fail
export verified_web_commit=true
expect pass
commit "$alice"
expect fail
